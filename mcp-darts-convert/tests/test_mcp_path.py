"""Agent -> DARTS over MCP: start the DARTS MCP mock (fake backend) and drive DartsMcpClient."""
import os, socket, subprocess, sys, time
import pytest
from darts_agent.config import Settings
from darts_agent.darts_mcp_client import DartsMcpClient
from darts_agent.graph import build_graph, run_conversion
from darts_agent.intent import rule_based_intent

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _free_port():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p


@pytest.fixture(scope="module")
def mock_url():
    port = _free_port()
    env = {**os.environ, "DARTS_TRANSPORT": "fake", "DATABRICKS_APP_PORT": str(port), "LOG_LEVEL": "WARNING",
           "MLFLOW_DISABLE_AGENT_HINT": "1"}
    proc = subprocess.Popen([sys.executable, "-m", "darts_mcp_mock.server"], cwd=ROOT, env=env,
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(50):
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close(); break
        except OSError:
            time.sleep(0.2)
    yield f"http://127.0.0.1:{port}/mcp"
    proc.terminate()


def test_mcp_client_roundtrip(mock_url):
    c = DartsMcpClient(mock_url, Settings(poll_interval_s=0.1), sleep=lambda _: None)
    res = c.convert("Convert SQL to PySpark", "q.sql", "SELECT 1")
    assert res.status["status"] == "COMPLETED" and res.zip_bytes[:2] == b"PK"


def test_mcp_client_unknown_run(mock_url):
    from darts_agent.darts_client import DartsError
    with pytest.raises(DartsError, match="not found"):
        DartsMcpClient(mock_url, Settings()).get_status("nope")


def test_graph_over_mcp_with_follow_up(mock_url):
    s = Settings(poll_interval_s=0.1, llm_endpoint=None, volume_path="", warehouse_id=None, followup_send_file=False)
    g = build_graph(client=DartsMcpClient(mock_url, s, sleep=lambda _: None), settings=s,
                    intent_fn=lambda r, a, b, settings=None, has_previous=False: rule_based_intent(r, a, b, has_previous))
    out = run_conversion(g, {"request": "convert this sql to pyspark", "source_code": "SELECT 1"}, "chat-mcp")
    assert out["status"] == "completed" and out["generated_files"][0]["syntax_ok"]
    again = run_conversion(g, {"request": "now use window functions"}, "chat-mcp")
    assert again["status"] == "completed" and again["run_kind"] == "follow_up" and again["run_id"] == out["run_id"]
