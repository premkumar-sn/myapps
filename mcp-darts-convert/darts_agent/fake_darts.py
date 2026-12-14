"""In-process fake of the DARTS API.

Reproduces the mock at https://mockapi-3gez.onrender.com (multipart only, 415 on JSON,
ACCEPTED -> PROCESSING -> COMPLETED, zip result, 503 while waking up), plus the session contract
the team asked for:
  * POST /runs may carry a run_id field: "0"/absent = new run (file required);
    an existing run_id = follow-up on that run (same run_id returned, file optional).
    strict_file=True mimics today's mock, which requires a file on every POST.
    echo_run_id=True mimics today's mock using a run_id of "0" as the run's id.
  * get_status may carry DownloadFile (download_file=None leaves it out, like today's mock).
"""
import io
import re
import uuid
import zipfile

import httpx

PYSPARK = '''from pyspark.sql import functions as F

result_df = orders_df.groupBy("o_orderkey").agg(F.sum("o_totalprice").alias("total"))
result_df.show()
'''


def _form_field(body: bytes, name: str) -> str | None:
    # part headers: Content-Disposition (maybe with filename) and optionally Content-Type, then a blank line
    m = re.search(rb'name="' + re.escape(name.encode()) + rb'"[^\r\n]*\r\n(?:[^\r\n]+\r\n)*\r\n(.*?)\r\n--',
                  body, re.S)
    return m.group(1).decode() if m else None


class FakeDarts:
    def __init__(self, cold_start_503s=1, polls_until_done=2, fail_run=False, download_file=None,
                 strict_file=False, new_run_id_on_follow_up=False,
                 echo_run_id=False):
        self.cold = cold_start_503s
        self.polls_until_done = polls_until_done
        self.fail_run = fail_run
        self.download_file = download_file
        self.strict_file = strict_file
        self.new_run_id_on_follow_up = new_run_id_on_follow_up
        self.echo_run_id = echo_run_id
        self.runs = {}
        self.submissions = []  # raw multipart bodies
        self.results_fetched = []  # run_ids whose result was downloaded

    def handler(self, req: httpx.Request) -> httpx.Response:
        if self.cold > 0:
            self.cold -= 1
            return httpx.Response(503, text="Render - Application loading")
        path = req.url.path.split("/api/v1")[-1] if "/api/v1" in req.url.path else req.url.path.split("/proxy")[-1]
        if req.method == "POST" and path == "/runs":
            ctype = req.headers.get("content-type", "")
            if not ctype.startswith("multipart/form-data"):
                return httpx.Response(415)
            body = req.content
            if _form_field(body, "instructions") is None:
                return httpx.Response(400, json={"error": "instructions is required."})
            has_file = b'name="file"' in body
            run_id = _form_field(body, "run_id")
            follow_up = run_id not in (None, "", "0")
            if follow_up and run_id not in self.runs:
                return httpx.Response(404, json={"error": f"Run '{run_id}' not found."})
            if not has_file and (self.strict_file or not follow_up):
                return httpx.Response(400, json={"error": "A non-empty file attachment is required."})
            if not follow_up and run_id == "0" and self.echo_run_id:  # like the mock: "0" becomes the run's id
                rid = "0"
            else:
                rid = str(uuid.uuid4()) if not follow_up or self.new_run_id_on_follow_up else run_id
            self.runs[rid] = 0
            self.submissions.append(body)
            return httpx.Response(202, json={"run_id": rid, "status": "ACCEPTED", "progress_percentage": 0,
                                             "message": "Transformation request accepted",
                                             "submitted_at": "2026-11-30T10:00:11.6636615Z"})
        parts = path.strip("/").split("/")
        if req.method == "GET" and parts[0] == "runs":
            rid = parts[1]
            if rid not in self.runs:
                return httpx.Response(404, json={"error": f"Run '{rid}' not found."})
            if len(parts) == 3 and parts[2] == "result":
                self.results_fetched.append(rid)
                buf = io.BytesIO()
                with zipfile.ZipFile(buf, "w") as z:
                    z.writestr("transformed_script.py", PYSPARK)
                return httpx.Response(200, content=buf.getvalue(), headers={"content-type": "application/zip"})
            self.runs[rid] += 1
            if self.fail_run:
                st, pct, msg = "FAILED", 40, "Conversion failed: unsupported construct"
            elif self.runs[rid] >= self.polls_until_done:
                st, pct, msg = "COMPLETED", 100, "Transformation completed successfully"
            else:
                st, pct, msg = "PROCESSING", 50, "Converting SQL into PySpark"
            body = {"run_id": rid, "status": st, "progress_percentage": pct, "message": msg,
                    "submitted_at": "2026-11-30T10:00:11.6636615Z",
                    "completed_at": "2026-11-30T10:03:50.4763789Z" if st == "COMPLETED" else None}
            if st == "COMPLETED" and self.download_file is not None:
                body["DownloadFile"] = self.download_file
            return httpx.Response(200, json=body)
        return httpx.Response(404)
