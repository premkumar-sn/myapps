# Databricks notebook source
# MAGIC %md
# MAGIC # Spike: can the UC connection proxy carry the DARTS multipart upload?
# MAGIC Run this **first**. The mock `POST /runs` only accepts `multipart/form-data` and returns a zip,
# MAGIC and the Databricks docs only show JSON bodies through the proxy. If cell 3 fails, switch the
# MAGIC app to `DARTS_TRANSPORT=direct` and ask the DARTS team for a JSON (base64) variant of `POST /runs`.
# MAGIC
# MAGIC Prereq: `sql/01_create_darts_connection.sql` has been run and you have `USE CONNECTION` on `darts_conn`.

# COMMAND ----------
# MAGIC %pip install -q httpx
# MAGIC %restart_python

# COMMAND ----------
import time, io, zipfile, httpx
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
BASE = f"{w.config.host}/api/2.0/unity-catalog/connections/darts_conn/proxy"
H = lambda: w.config.authenticate()

# 1) GET through the proxy (404 for an unknown run is the expected "it works" answer)
r = httpx.get(f"{BASE}/runs/does-not-exist", headers=H(), timeout=90)
print("GET via proxy:", r.status_code, r.text[:200])   # 503 = Render waking up; rerun after ~60 s

# COMMAND ----------
# 2) Multipart POST through the proxy
sql = "SELECT o_orderkey, SUM(o_totalprice) AS total FROM samples.tpch.orders GROUP BY o_orderkey"
r = httpx.post(f"{BASE}/runs", headers=H(), timeout=90,
               data={"instructions": "Convert this SQL to PySpark"},
               files={"file": ("query.sql", sql.encode(), "application/octet-stream")})
print("POST via proxy:", r.status_code, r.text[:300])
run_id = r.json()["run_id"]

# COMMAND ----------
# 3) Poll + download the zip (binary) through the proxy
for _ in range(30):
    st = httpx.get(f"{BASE}/runs/{run_id}", headers=H(), timeout=60).json()
    print(st["status"], st.get("progress_percentage"), st.get("message"))
    if st["status"] in ("COMPLETED", "FAILED", "CANCELLED"):
        break
    time.sleep(3)

r = httpx.get(f"{BASE}/runs/{run_id}/result", headers=H(), timeout=60)
print("result:", r.status_code, r.headers.get("content-type"), len(r.content), "bytes")
with zipfile.ZipFile(io.BytesIO(r.content)) as z:
    for n in z.namelist():
        print("----", n); print(z.read(n).decode())
