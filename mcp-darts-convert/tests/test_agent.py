import asyncio
import io
import json
import zipfile
from dataclasses import replace

import httpx
import pytest

from darts_agent.audit import AuditLogger, to_timestamp
from darts_agent.config import Settings
from darts_agent.darts_client import DartsClient, DartsError, DirectTransport, download_available
from darts_agent.graph import build_graph, run_conversion
from darts_agent.intent import _message_text, rule_based_intent
from darts_agent.postprocess import VolumeStore, unzip_result
from darts_agent.fake_darts import FakeDarts

SQL = "SELECT o_orderkey, SUM(o_totalprice) AS total FROM orders GROUP BY o_orderkey;"
# Target behaviour: follow-ups send no file. (The app default is true while the mock requires a file.)
S = Settings(darts_transport="direct", llm_endpoint=None, poll_interval_s=0, startup_retry_s=5, tool_wait_s=60,
             volume_path="", warehouse_id=None, followup_send_file=False)


class FakeAuditTables(AuditLogger):
    """Audit logger backed by an in-memory stand-in for the two Delta tables."""

    def __init__(self, settings=S):
        self.calls = []
        self.sessions = {}  # genie_session_id -> run_id
        super().__init__(settings, executor=self._run, background=False)

    def _run(self, sql, params):
        self.calls.append((sql, params))
        sid = params.get("genie_session_id", (None,))[0]
        if sql.startswith("SELECT"):
            return [[self.sessions[sid]]] if self.sessions.get(sid) not in (None, "", "0") else []
        if sql.startswith("MERGE") and params["run_id"][0]:
            if self.sessions.get(sid) in (None, "", "0"):  # first real run_id wins; a stale "0" is replaced
                self.sessions[sid] = params["run_id"][0]
        return []

    def events(self):
        return [p["event_type"][0] for sql, p in self.calls if sql.startswith("INSERT")]

    def history(self):
        return [p for sql, p in self.calls if sql.startswith("INSERT")]


def make_client(fake, settings=S):
    http = httpx.Client(transport=httpx.MockTransport(fake.handler))
    return DartsClient(DirectTransport("https://mock/api/v1", client=http), settings, sleep=lambda _: None)


def make_graph(fake, settings=S, store=None, audit=None):
    return build_graph(client=make_client(fake, settings), settings=settings, store=store,
                       audit=audit if audit is not None else FakeAuditTables(settings),
                       intent_fn=lambda r, s, t, settings=None, has_previous=False: rule_based_intent(r, s, t, has_previous))


def field(body: bytes, name: str):
    from darts_agent.fake_darts import _form_field
    return _form_field(body, name)


# ---- client -------------------------------------------------------------
def test_client_happy_path_with_cold_start():
    fake = FakeDarts(cold_start_503s=2)
    res = make_client(fake).convert("Convert SQL to PySpark", "q.sql", SQL)
    assert res.status["status"] == "COMPLETED"
    assert res.zip_bytes[:2] == b"PK"
    body = fake.submissions[0]
    assert b"Convert SQL to PySpark" in body and SQL.encode() in body
    assert field(body, "operation-type") == "CODE_TRANSFORM"


def test_client_sends_run_id_and_follow_up_without_file():
    fake = FakeDarts(cold_start_503s=0)
    c = make_client(fake)
    first = c.submit("convert", "q.sql", SQL, run_id="0")
    assert field(fake.submissions[0], "run_id") is None  # new run: field left out, DARTS assigns the id
    second = c.submit("use window functions", "q.sql", "", run_id=first["run_id"])
    assert second["run_id"] == first["run_id"]
    assert field(fake.submissions[1], "run_id") == first["run_id"]
    assert b'name="file"' not in fake.submissions[1]


def test_new_run_id_setting_and_run_id_zero_reply():
    fake = FakeDarts(cold_start_503s=0, echo_run_id=True)
    c = make_client(fake, replace(S, new_run_id="0"))
    with pytest.raises(DartsError, match="run_id '0'"):  # mock-style echo of "0" is refused, never stored
        c.submit("convert", "q.sql", SQL, run_id="0")
    assert field(fake.submissions[0], "run_id") == "0"
    assert make_client(fake).submit("convert", "q.sql", SQL, run_id="0")["run_id"] != "0"


def test_stale_run_id_zero_in_table_starts_a_new_run():
    fake, audit = FakeDarts(cold_start_503s=0, echo_run_id=True), FakeAuditTables()
    audit.sessions["chat-1"] = "0"  # row written by the previous version
    out = run_conversion(make_graph(fake, audit=audit), {"request": "Convert this SQL to PySpark", "source_code": SQL},
                         "chat-1")
    assert out["status"] == "completed" and out["run_kind"] == "new" and out["run_id"] != "0"
    assert field(fake.submissions[0], "run_id") is None
    assert audit.sessions["chat-1"] == out["run_id"]  # the stale "0" is replaced


def test_client_rejects_empty_file_for_new_run():
    with pytest.raises(DartsError, match="empty"):
        make_client(FakeDarts(cold_start_503s=0)).submit("x", "q.sql", "", run_id="0")


def test_client_failed_run_raises_or_returns():
    c = make_client(FakeDarts(cold_start_503s=0, fail_run=True))
    with pytest.raises(DartsError, match="FAILED"):
        c.convert("x", "q.sql", SQL)
    run_id = c.submit("x", "q.sql", SQL)["run_id"]
    assert c.wait(run_id, raise_on_failure=False)["status"] == "FAILED"


def test_client_wait_returns_status_on_timeout_when_asked():
    c = make_client(FakeDarts(cold_start_503s=0, polls_until_done=5))
    run_id = c.submit("x", "q.sql", SQL)["run_id"]
    assert c.wait(run_id, timeout_s=0, raise_on_timeout=False)["status"] == "PROCESSING"


@pytest.mark.parametrize("status,expected", [
    ({}, True), ({"DownloadFile": True}, True), ({"DownloadFile": False}, False),
    ({"downloadFile": "false"}, False), ({"download_file": "true"}, True), ({"DOWNLOADFILE": 0}, False),
])
def test_download_available(status, expected):
    assert download_available(status) is expected


# ---- intent -------------------------------------------------------------
@pytest.mark.parametrize("text,previous,expected", [
    ("Convert this SQL to PySpark", False, "code_conversion"),
    ("Can you migrate my T-SQL stored proc into pyspark?", False, "code_conversion"),
    ("sql to pyspark please", False, "code_conversion"),
    ("Explain what this query does", False, "unsupported"),
    ("Write a new ETL pipeline for orders", False, "unsupported"),
    ("Now use window functions", True, "code_modification"),
    ("Rename the columns to snake_case", True, "code_modification"),
    ("Now use window functions", False, "unsupported"),
    ("Explain what this query does", True, "unsupported"),
])
def test_rule_intent(text, previous, expected):
    assert rule_based_intent(text, has_previous=previous).intent == expected


def test_llm_content_blocks_are_read():
    blocks = [{"type": "reasoning", "summary": []}, {"type": "text", "text": '{"intent": "code_conversion"}'}]
    assert _message_text(blocks) == '{"intent": "code_conversion"}'
    assert _message_text("plain") == "plain"


# ---- post-processing ----------------------------------------------------
def test_unzip_skips_unsafe_entries():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("ok/a.py", "x = 1\n")
        z.writestr("../evil.py", "x = 1\n")
        z.writestr("/abs.py", "x = 1\n")
        z.writestr("bad.py", "def (:\n")
    files = {f.path: f for f in unzip_result(buf.getvalue())}
    assert set(files) == {"ok/a.py", "bad.py"}
    assert files["ok/a.py"].syntax_ok and not files["bad.py"].syntax_ok


# ---- session flow -------------------------------------------------------
def test_new_session_submits_run_id_zero_with_file():
    fake, audit = FakeDarts(), FakeAuditTables()
    out = run_conversion(make_graph(fake, audit=audit), {"request": "Convert this SQL to PySpark", "source_code": SQL},
                         "chat-1")
    assert out["status"] == "completed", out
    assert out["run_kind"] == "new" and out["chat_session_id"] == "chat-1"
    assert field(fake.submissions[0], "run_id") is None and SQL.encode() in fake.submissions[0]
    assert out["generated_files"][0]["path"] == "transformed_script.py" and out["generated_files"][0]["syntax_ok"]
    assert out["primary_file"]["file_name"] == "transformed_script.py"
    assert out["status_response"]["status"] == "COMPLETED"
    assert "groupBy" in out["message"]
    assert audit.events() == ["SUBMITTED", "COMPLETED"]
    assert audit.sessions["chat-1"] == out["run_id"]
    assert json.loads(audit.history()[-1]["status_response"][0])["status"] == "COMPLETED"


def test_follow_up_reuses_run_id_without_file():
    fake, audit = FakeDarts(cold_start_503s=0), FakeAuditTables()
    g = make_graph(fake, audit=audit)
    first = run_conversion(g, {"request": "Convert this SQL to PySpark", "source_code": SQL}, "chat-1")
    second = run_conversion(g, {"request": "Now use window functions"}, "chat-1")
    assert second["status"] == "completed", second
    assert second["run_kind"] == "follow_up" and second["run_id"] == first["run_id"]
    assert second["intent"]["intent"] == "code_modification"
    body = fake.submissions[1]
    assert field(body, "run_id") == first["run_id"]
    assert b'name="file"' not in body
    assert "Apply the following change" in field(body, "instructions")


def test_follow_up_found_in_delta_after_app_restart():
    fake, audit = FakeDarts(cold_start_503s=0), FakeAuditTables()
    first = run_conversion(make_graph(fake, audit=audit), {"request": "Convert this SQL to PySpark", "source_code": SQL},
                           "chat-1")
    restarted = make_graph(fake, audit=audit)  # new in-memory state, same Delta tables
    second = run_conversion(restarted, {"request": "Rename the columns to snake_case"}, "chat-1")
    assert second["status"] == "completed", second
    assert second["run_kind"] == "follow_up" and field(fake.submissions[1], "run_id") == first["run_id"]
    assert any(sql.startswith("SELECT run_id FROM workspace.darts.conversion_audit_log ") for sql, _ in audit.calls)


def test_follow_up_resends_file_when_configured_for_todays_mock():
    settings = replace(S, followup_send_file=True)
    fake = FakeDarts(cold_start_503s=0, strict_file=True)  # like today's mock: file on every POST
    g = make_graph(fake, settings=settings)
    first = run_conversion(g, {"request": "Convert this SQL to PySpark", "source_code": SQL}, "chat-1")
    second = run_conversion(g, {"request": "Now use window functions"}, "chat-1")
    assert second["status"] == "completed", second
    assert SQL.encode() in fake.submissions[1] and field(fake.submissions[1], "run_id") == first["run_id"]


def test_every_query_in_a_chat_sends_the_first_run_id():
    fake, audit = FakeDarts(cold_start_503s=0), FakeAuditTables()
    g = make_graph(fake, audit=audit)
    outs = [run_conversion(g, {"request": "Convert this SQL to PySpark", "source_code": SQL}, "chat-1")]
    for req in ("Now use window functions", "Rename the columns to snake_case", "Add comments"):
        outs.append(run_conversion(g, {"request": req}, "chat-1"))
    first = outs[0]["run_id"]
    assert [field(b, "run_id") for b in fake.submissions] == [None, first, first, first]
    assert {o["run_id"] for o in outs} == {first} and all(o["status"] == "completed" for o in outs)
    assert audit.sessions == {"chat-1": first}
    assert {p["run_id"][0] for p in audit.history()} == {first}


def test_session_keeps_first_run_id_when_darts_returns_new_ones():
    fake, audit = FakeDarts(cold_start_503s=0, new_run_id_on_follow_up=True), FakeAuditTables()
    g = make_graph(fake, audit=audit)
    first = run_conversion(g, {"request": "Convert this SQL to PySpark", "source_code": SQL}, "chat-1")
    second = run_conversion(g, {"request": "Now use window functions"}, "chat-1")
    third = run_conversion(g, {"request": "Rename the columns to snake_case"}, "chat-1")
    assert second["status"] == third["status"] == "completed"
    assert second["run_id"] == third["run_id"] == first["run_id"]  # session run id
    assert second["darts_run_id"] != first["run_id"] and third["darts_run_id"] != second["darts_run_id"]
    assert field(fake.submissions[1], "run_id") == field(fake.submissions[2], "run_id") == first["run_id"]
    assert audit.sessions["chat-1"] == first["run_id"]
    restarted = run_conversion(make_graph(fake, audit=audit), {"request": "Add comments"}, "chat-1")
    assert field(fake.submissions[3], "run_id") == first["run_id"] and restarted["run_id"] == first["run_id"]


def test_download_file_false_skips_get_result():
    fake, audit = FakeDarts(download_file=False), FakeAuditTables()
    out = run_conversion(make_graph(fake, audit=audit), {"request": "Convert this SQL to PySpark", "source_code": SQL})
    assert out["status"] == "completed" and out["download_file"] is False
    assert fake.results_fetched == [] and out["generated_files"] == []
    assert out["status_response"]["DownloadFile"] is False
    assert "DownloadFile = false" in out["message"]
    assert audit.events() == ["SUBMITTED", "COMPLETED"]


def test_download_file_true_fetches_result():
    fake = FakeDarts(download_file=True)
    out = run_conversion(make_graph(fake), {"request": "Convert this SQL to PySpark", "source_code": SQL})
    assert out["download_file"] is True and fake.results_fetched == [out["run_id"]] and out["generated_files"]


def test_failed_run_skips_get_result_and_returns_status():
    fake, audit = FakeDarts(cold_start_503s=0, fail_run=True), FakeAuditTables()
    out = run_conversion(make_graph(fake, audit=audit), {"request": "convert sql to pyspark", "source_code": SQL}, "c")
    assert out["status"] == "failed" and "FAILED" in out["error"]
    assert out["status_response"]["status"] == "FAILED" and fake.results_fetched == []
    assert audit.events() == ["SUBMITTED", "FAILED"]
    last = audit.history()[-1]
    assert last["status"][0] == "FAILED" and json.loads(last["status_response"][0])["status"] == "FAILED"


def test_processing_then_resume_with_run_id():
    settings = replace(S, tool_wait_s=0)
    audit = FakeAuditTables(settings)
    g = make_graph(FakeDarts(cold_start_503s=0, polls_until_done=2), settings=settings, audit=audit)
    first = run_conversion(g, {"request": "Convert this SQL to PySpark", "source_code": SQL}, "s1")
    assert first["status"] == "processing" and first["run_id"] in first["message"]
    second = run_conversion(g, {"request": "get the result", "resume_run_id": first["run_id"]}, "s1")
    assert second["status"] == "completed", second
    assert second["run_id"] == first["run_id"] and second["run_kind"] == "resume" and second["generated_files"]
    assert audit.events() == ["SUBMITTED", "PROCESSING", "COMPLETED"]


def test_volume_records_per_turn(tmp_path):
    store = VolumeStore(str(tmp_path), local=True)
    g = make_graph(FakeDarts(cold_start_503s=0), store=store)
    first = run_conversion(g, {"request": "Convert this SQL to PySpark", "source_code": SQL,
                               "download_base_url": "https://app.example"}, "chat-1")
    second = run_conversion(g, {"request": "Now use window functions", "download_base_url": "https://app.example"},
                            "chat-1")
    run_dir = tmp_path / first["run_id"]
    for out in (first, second):
        turn = run_dir / out["request_id"]
        assert zipfile.is_zipfile(turn / "response.zip")
        assert (turn / "extracted" / "transformed_script.py").read_text().startswith("from pyspark")
        assert json.loads((turn / "status_response.json").read_text())["status"] == "COMPLETED"
        assert json.loads((turn / "final_response.json").read_text())["run_id"] == first["run_id"]
        assert out["artifacts"]["download_url"] == f"https://app.example/download/{first['run_id']}/{out['request_id']}"
        assert out["artifacts"]["download_url"] in out["message"]
    meta = json.loads((run_dir / "session_metadata.json").read_text())
    assert meta["chat_session_id"] == "chat-1" and meta["latest_request_id"] == second["request_id"]


def test_declined_and_missing_source():
    fake, audit = FakeDarts(cold_start_503s=0), FakeAuditTables()
    g = make_graph(fake, audit=audit)
    out = run_conversion(g, {"request": "Explain this query", "source_code": SQL})
    assert out["status"] == "declined" and fake.submissions == [] and audit.events() == ["DECLINED"]
    out = run_conversion(g, {"request": "convert sql to pyspark"})
    assert out["status"] == "failed" and "No source code" in out["error"]


# ---- audit --------------------------------------------------------------
def test_audit_statements_and_timestamps():
    audit = FakeAuditTables()
    audit.log_event(genie_session_id="g1", request_id="r1", run_id="run1", caller="a@b.com", instruction="i",
                    status="COMPLETED", event_type="COMPLETED", submitted_at="2026-11-30T10:00:11.6636615Z",
                    completed_at="2026-11-30T10:03:50Z", result={"status": "completed"},
                    status_response={"status": "COMPLETED"})
    audit.upsert_session(genie_session_id="g1", request_id="r1", run_id="run1", caller="a@b.com", status="COMPLETED",
                         status_response={"status": "COMPLETED"})
    (ins, p1), (merge, p2) = audit.calls
    assert ins.startswith("INSERT INTO workspace.darts.conversion_audit_log_history")
    assert merge.startswith("MERGE INTO workspace.darts.conversion_audit_log ")
    assert "status_response" in ins and "status_response" in merge
    assert p1["submitted_at"] == ("2026-11-30 10:00:11.663661", "TIMESTAMP")
    assert p1["completed_at"] == ("2026-11-30 10:03:50.000000", "TIMESTAMP")
    assert json.loads(p1["result"][0]) == {"status": "completed"}
    assert json.loads(p2["status_response"][0]) == {"status": "COMPLETED"}
    assert audit.lookup_run_id("g1") == "run1" and audit.lookup_run_id("other") is None
    assert to_timestamp("garbage") is None and to_timestamp(None) is None


def test_audit_disabled_without_warehouse():
    a = AuditLogger(S)
    assert a.enabled is False and a.lookup_run_id("g") is None
    a.log_event(genie_session_id="g", request_id="r", run_id=None, caller=None, instruction=None,
                status="X", event_type="X")  # no-op, no error


def test_audit_failure_does_not_break_conversion_and_memory_fallback_works():
    def boom(sql, params):
        raise RuntimeError("warehouse down")
    fake = FakeDarts(cold_start_503s=0)
    g = make_graph(fake, audit=AuditLogger(S, executor=boom, background=False))
    first = run_conversion(g, {"request": "Convert this SQL to PySpark", "source_code": SQL}, "chat-1")
    second = run_conversion(g, {"request": "Now use window functions"}, "chat-1")
    assert first["status"] == second["status"] == "completed"
    assert second["run_kind"] == "follow_up" and second["run_id"] == first["run_id"]  # from in-memory state


# ---- MCP surface --------------------------------------------------------
def test_mcp_single_tool_registered():
    from darts_agent.mcp_server import mcp
    tools = {t.name: t for t in asyncio.run(mcp.list_tools())}
    assert set(tools) == {"convert_code"}
    props = tools["convert_code"].inputSchema["properties"]
    assert "ONLY" in tools["convert_code"].description
    assert {"request", "chat_session_id", "source_code", "resume_run_id"} <= set(props)
    assert not {"ctx", "conversation_id", "output_folder"} & set(props)
    assert "chat_session_id" in tools["convert_code"].inputSchema.get("required", [])
    assert "THREAD ID" in tools["convert_code"].description


@pytest.mark.parametrize("value,expected", [
    (174478305916692, "174478305916692"), ("174478305916692", "174478305916692"), (" 42 ", "42"),
    ('"42"', "42"), ("", None), (None, None), ("null", None), (True, None), ("x" * 200, None),
])
def test_normalize_session_id(value, expected):
    from darts_agent.mcp_server import normalize_session_id
    assert normalize_session_id(value) == expected


def test_genie_thread_id_is_the_session_key():
    fake, audit = FakeDarts(cold_start_503s=0), FakeAuditTables()
    g = make_graph(fake, audit=audit)
    out = run_conversion(g, {"request": "Convert this SQL to PySpark", "source_code": SQL,
                             "session_id_source": "genie_thread_id"}, "174478305916692")
    assert out["chat_session_id"] == out["genie_session_id"] == "174478305916692"
    assert out["session_id_source"] == "genie_thread_id"
    assert audit.sessions == {"174478305916692": out["run_id"]}
    assert {p["genie_session_id"][0] for p in audit.history()} == {"174478305916692"}
    generated = run_conversion(g, {"request": "Convert this SQL to PySpark", "source_code": SQL})
    assert generated["session_id_source"] == "generated" and generated["chat_session_id"] != "174478305916692"


def test_download_route(tmp_path, monkeypatch):
    from starlette.testclient import TestClient
    from darts_agent import mcp_server
    store = VolumeStore(str(tmp_path), local=True)
    store.write(store.path("run-1", "req-1", "response.zip"), b"PK\x03\x04zip")
    monkeypatch.setattr(mcp_server, "_store", store)
    with TestClient(mcp_server.build_app()) as c:
        r = c.get("/download/run-1/req-1")
        assert r.status_code == 200 and r.content == b"PK\x03\x04zip"
        assert r.headers["content-type"] == "application/zip"
        assert 'filename="darts_run-1_req-1.zip"' in r.headers["content-disposition"]
        assert c.get("/download/run-1/missing").status_code == 404
        assert c.get("/download/run-1/..%2Fx").status_code in (400, 404)


def test_responses_agent_wrapper():
    from mlflow.types.responses import ResponsesAgentRequest
    from darts_agent.responses_agent import DartsConversionAgent
    agent = DartsConversionAgent(graph=make_graph(FakeDarts()))
    resp = agent.predict(ResponsesAgentRequest(
        input=[{"role": "user", "content": "Convert this SQL to PySpark"}],
        custom_inputs={"source_code": SQL, "chat_session_id": "chat-9"}))
    assert resp.custom_outputs["status"] == "completed" and resp.custom_outputs["chat_session_id"] == "chat-9"
    assert "transformed_script.py" in resp.output[0].model_dump()["content"][0]["text"]


def test_fake_transport_from_settings():
    c = DartsClient.from_settings(Settings(darts_transport="fake", poll_interval_s=0))
    c.sleep = lambda _: None
    assert c.convert("convert sql to pyspark", "q.sql", SQL).zip_bytes[:2] == b"PK"


def test_cors_preflight_allowed_for_workspace_origin():
    from starlette.testclient import TestClient
    from darts_agent.mcp_server import build_app
    origin = "https://dbc-12345678-abcd.cloud.databricks.com"
    with TestClient(build_app()) as c:
        r = c.options("/mcp", headers={"Origin": origin, "Access-Control-Request-Method": "POST",
                                        "Access-Control-Request-Headers": "content-type,authorization,mcp-protocol-version"})
        assert r.status_code == 200, r.text
        assert r.headers["access-control-allow-origin"] == origin
        bad = c.options("/mcp", headers={"Origin": "https://evil.example.com", "Access-Control-Request-Method": "POST"})
        assert "access-control-allow-origin" not in bad.headers
