"""
DARTS Custom Agent
------------------
Exposes the DARTS conversion service two ways:

  1. An MCP server (Streamable HTTP) at /mcp, for Genie Code. Its single
     tool, `convert_sql_to_pyspark`, should be called only when the user
     asks to convert SQL to PySpark code for a file.
  2. A plain POST /invocations endpoint for local use and direct callers.

Both run the same flow:
  1. POSTs {question, file} to the upstream API and gets a run_id.
  2. Polls the status endpoint every 5 s until status == "COMPLETED".
  3. Downloads the result ZIP. The MCP tool unpacks it and returns the
     converted code; /invocations returns it base64-encoded.
"""

import base64
import io
import os
import time
import logging
import zipfile
from typing import Optional, Tuple

import requests
from flask import Flask, request, jsonify

from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from starlette.middleware.cors import CORSMiddleware
from starlette.middleware.wsgi import WSGIMiddleware

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

BASE_URL = "https://mockapi-3gez.onrender.com/api/v1"
SUBMIT_URL = f"{BASE_URL}/runs"
POLL_INTERVAL_SECONDS = 5
MAX_POLL_ATTEMPTS = 120  # 10 minutes ceiling

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# In-memory run store  {run_id: metadata_dict}
# ---------------------------------------------------------------------------
_run_store: dict = {}


# ---------------------------------------------------------------------------
# Audit log (Delta table) — best-effort; failures are logged, never raised.
# The app authenticates to the workspace via its own service principal
# (DATABRICKS_HOST / DATABRICKS_CLIENT_ID / DATABRICKS_CLIENT_SECRET are
# injected into every Databricks App by default).
# ---------------------------------------------------------------------------
AUDIT_TABLE_ENV = "DARTS_AUDIT_TABLE"
AUDIT_WAREHOUSE_ENV = "DATABRICKS_WAREHOUSE_ID"
AUDIT_RESULT_SAMPLE_CHARS = 2000

_audit_client = None  # lazy singleton WorkspaceClient


def _audit_write(statement: str, parameters: Optional[dict] = None) -> None:
    """Execute one audit SQL statement against the warehouse. Never raises."""
    try:
        table = os.environ.get(AUDIT_TABLE_ENV)
        warehouse_id = os.environ.get(AUDIT_WAREHOUSE_ENV)
        if not table or not warehouse_id:
            logger.warning(
                "Audit env vars (%s, %s) not set; skipping audit write.",
                AUDIT_TABLE_ENV, AUDIT_WAREHOUSE_ENV,
            )
            return

        global _audit_client
        if _audit_client is None:
            from databricks.sdk import WorkspaceClient
            _audit_client = WorkspaceClient()

        # The parameter class was renamed across databricks-sdk versions
        # (SqlStatementParameter -> StatementParameterListItem); import
        # whichever this runtime provides.
        try:
            from databricks.sdk.service.sql import StatementParameterListItem as _SqlParam
        except ImportError:  # older SDK
            from databricks.sdk.service.sql import SqlStatementParameter as _SqlParam
        sql_params = []
        for pname, pvalue in (parameters or {}).items():
            is_str = isinstance(pvalue, str)
            sql_params.append(_SqlParam(
                name=pname,
                value=pvalue if is_str else str(pvalue),
                type="STRING" if is_str else "INT",
            ))

        resp = _audit_client.statement_execution.execute_statement(
            warehouse_id=warehouse_id,
            statement=statement.format(table=table),
            parameters=sql_params,
            wait_timeout="50s",
        )
        state = None
        if resp.status and resp.status.state:
            state = resp.status.state.value if hasattr(resp.status.state, "value") else resp.status.state
        if state != "SUCCEEDED":
            err = resp.status.error.message if (resp.status and resp.status.error) else None
            logger.warning(
                
                "Audit write did not succeed (state=%s, error=%s, warehouse=%s, statement=%.300s)",
                state, err, warehouse_id, statement,
            )
    except Exception as exc:  # noqa: BLE001 — the audit log must never break a conversion
        logger.warning(
            "Audit write failed (non-fatal): %s [warehouse=%s, table_env=%s, statement=%.300s]",
            exc, os.environ.get(AUDIT_WAREHOUSE_ENV), os.environ.get(AUDIT_TABLE_ENV), statement,
            exc_info=True,
        )


def audit_submit(run_id: str, caller: str, filename: str, instructions: str) -> None:
    """Insert a PROCESSING row for a freshly submitted DARTS run."""
    _audit_write(
        "INSERT INTO {table} (run_id, caller, filename, instructions, submitted_at, status) "
        "VALUES (:run_id, :caller, :filename, :instructions, current_timestamp(), 'PROCESSING')",
        {
            "run_id": run_id,
            "caller": caller,
            "filename": filename,
            "instructions": (instructions or "")[:1000],
        },
    )


def audit_finish(
    run_id: str,
    status: str,
    progress: Optional[int] = None,
    error: Optional[str] = None,
    result_sample: Optional[str] = None,
) -> None:
    """Update the audit row with the terminal state of a DARTS run."""
    sets = ["status = :status", "completed_at = current_timestamp()"]
    params: dict = {"run_id": run_id, "status": status}
    if progress is not None:
        sets.append("progress = :progress")
        params["progress"] = int(progress)
    if error is not None:
        sets.append("error = :error")
        params["error"] = str(error)[:2000]
    if result_sample is not None:
        sets.append("result_sample = :result_sample")
        params["result_sample"] = result_sample[:AUDIT_RESULT_SAMPLE_CHARS]
    _audit_write(
        "UPDATE {table} SET " + ", ".join(sets) + " WHERE run_id = :run_id",
        params,
    )


def audit_selftest() -> None:
    """Probe the audit path once at startup so failures surface in app logs."""
    probe_run_id = f"startup-selftest-{int(time.time())}"
    logger.info("Audit self-test starting (probe_run_id=%s)", probe_run_id)
    _audit_write(
        "INSERT INTO {table} (run_id, caller, filename, instructions, submitted_at, status) "
        "VALUES (:run_id, 'startup-selftest', 'probe.txt', 'audit path probe', current_timestamp(), 'PROCESSING')",
        {"run_id": probe_run_id},
    )
    _audit_write(
        "DELETE FROM {table} WHERE run_id = :run_id",
        {"run_id": probe_run_id},
    )
    logger.info("Audit self-test finished (probe_run_id=%s)", probe_run_id)


# ---------------------------------------------------------------------------
# Shared DARTS flow (used by both the Flask endpoint and the MCP tool)
# ---------------------------------------------------------------------------
class DartsError(Exception):
    """Raised when the upstream DARTS run fails or cannot be completed."""


def run_darts_conversion(
    file_bytes: bytes, filename: str, question: str, caller: str = "unknown"
) -> Tuple[bytes, str, str]:
    """
    Submit a file + question to the upstream DARTS API, poll to completion,
    and return (result_zip_bytes, result_filename, run_id).
    """
    logger.info("Submitting run for question: %s (file: %s)", question[:120], filename)
    try:
        submit_resp = requests.post(
            SUBMIT_URL,
            files={"file": (filename, io.BytesIO(file_bytes))},
            # The upstream API requires the field to be named "instructions"
            # (it rejects "question" with HTTP 400).
            data={"instructions": question},
            timeout=30,
        )
        submit_resp.raise_for_status()
    except Exception as exc:
        logger.error("Submit failed: %s", exc)
        raise DartsError(f"upstream submit failed: {exc}") from exc

    try:
        submit_json = submit_resp.json()
    except ValueError as exc:
        raise DartsError(f"upstream returned a non-JSON response: {submit_resp.text[:200]}") from exc

    run_id: Optional[str] = submit_json.get("run_id")
    if not run_id:
        raise DartsError(f"upstream did not return a run_id: {submit_json}")

    # Store the run metadata in memory
    _run_store[run_id] = submit_json
    logger.info("Run submitted. run_id=%s", run_id)
    audit_submit(run_id, caller, filename, question)

    # Poll until COMPLETED (or terminal failure)
    poll_url = f"{BASE_URL}/runs/{run_id}"
    status = submit_json.get("status", "PROCESSING")

    for attempt in range(1, MAX_POLL_ATTEMPTS + 1):
        if status == "COMPLETED":
            break

        if status in ("FAILED", "CANCELLED"):
            logger.error("Run %s ended with status %s", run_id, status)
            audit_finish(run_id, "FAILED", error=f"run ended with status {status}")
            raise DartsError(f"run {run_id} ended with status {status}")

        logger.info("Poll attempt %d/%d — run_id=%s status=%s", attempt, MAX_POLL_ATTEMPTS, run_id, status)
        time.sleep(POLL_INTERVAL_SECONDS)

        try:
            poll_resp = requests.get(poll_url, timeout=15)
            poll_resp.raise_for_status()
        except requests.RequestException as exc:
            logger.warning("Poll request failed (attempt %d): %s", attempt, exc)
            continue

        try:
            poll_json = poll_resp.json()
        except ValueError:
            logger.warning("Poll response was not JSON (attempt %d)", attempt)
            continue

        status = poll_json.get("status", status)
        _run_store[run_id] = poll_json  # keep the latest snapshot
    else:
        audit_finish(run_id, "FAILED", error="timed out waiting for the run to complete")
        raise DartsError(f"timed out waiting for run {run_id} to complete")

    # Download the result ZIP
    result_url = f"{BASE_URL}/runs/{run_id}/result"
    logger.info("Fetching result from %s", result_url)
    try:
        result_resp = requests.get(result_url, timeout=60)
        result_resp.raise_for_status()
    except requests.RequestException as exc:
        logger.error("Result download failed: %s", exc)
        audit_finish(run_id, "FAILED", error=f"result download failed: {exc}")
        raise DartsError(f"result download failed for run {run_id}: {exc}") from exc

    # Try to infer filename from Content-Disposition, fall back to default
    content_disp = result_resp.headers.get("Content-Disposition", "")
    result_filename = "result.zip"
    if "filename=" in content_disp:
        result_filename = content_disp.split("filename=")[-1].strip().strip('"')

    logger.info("Run %s completed. Downloaded %d bytes.", run_id, len(result_resp.content))

    # Peek inside the result ZIP for the audit sample (best-effort)
    result_sample = None
    try:
        with zipfile.ZipFile(io.BytesIO(result_resp.content)) as zf:
            for name in zf.namelist():
                if name.endswith("/"):  # directory entry
                    continue
                result_sample = zf.read(name).decode("utf-8", errors="replace")
                break
    except zipfile.BadZipFile:
        result_sample = "(result was not a valid ZIP)"
    progress = _run_store.get(run_id, {}).get("progress_percentage")
    audit_finish(run_id, "COMPLETED", progress=progress, result_sample=result_sample)

    return result_resp.content, result_filename, run_id


# ---------------------------------------------------------------------------
# Flask app (plain HTTP interface)
# ---------------------------------------------------------------------------
flask_app = Flask(__name__)


# ---------------------------------------------------------------------------
# Health probe (Databricks requires this)
# ---------------------------------------------------------------------------
@flask_app.get("/health")
def health():
    return jsonify({"status": "ok"})


# ---------------------------------------------------------------------------
# Main HTTP endpoint (direct callers)
# ---------------------------------------------------------------------------
@flask_app.post("/invocations")
def invocations():
    """
    Accept JSON body:
        {
            "question": "...",
            "file": "<base64-encoded bytes>",
            "filename": "optional_name.sql"   // optional
        }

    Returns JSON:
        {
            "run_id": "...",
            "status": "COMPLETED",
            "result_filename": "result.zip",
            "result_file": "<base64-encoded zip bytes>"
        }
    """
    payload = request.get_json(force=True, silent=True) or {}

    question: str = payload.get("question", "")
    file_b64: Optional[str] = payload.get("file")
    filename: str = payload.get("filename", "upload.bin")

    if not question:
        return jsonify({"error": "field 'question' is required"}), 400
    if not file_b64:
        return jsonify({"error": "field 'file' (base64-encoded) is required"}), 400

    try:
        file_bytes = base64.b64decode(file_b64)
    except Exception as exc:
        return jsonify({"error": f"could not base64-decode 'file': {exc}"}), 400

    try:
        zip_bytes, result_filename, run_id = run_darts_conversion(
            file_bytes, filename, question, caller="http:/invocations"
        )
    except DartsError as exc:
        return jsonify({"error": str(exc)}), 502

    result_b64 = base64.b64encode(zip_bytes).decode("utf-8")

    return jsonify(
        {
            "run_id": run_id,
            "status": "COMPLETED",
            "result_filename": result_filename,
            "result_file": result_b64,
        }
    )


# ---------------------------------------------------------------------------
# MCP server (for Genie Code) — Streamable HTTP at /mcp
# ---------------------------------------------------------------------------
mcp = FastMCP(
    "darts-sql-to-pyspark",
    stateless_http=True,  # Genie Code custom MCP servers must be stateless
    json_response=True,   # plain JSON responses instead of SSE
    # DNS-rebinding protection must be disabled here: this app is served
    # under a *.databricksapps.com domain (not localhost), and Databricks'
    # front-end already enforces Host-header validation and OAuth auth.
    transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
)


@mcp.tool(
    name="convert_sql_to_pyspark",
    description=(
        "Convert SQL code to PySpark code using the DARTS conversion service. "
        "Call this tool ONLY when the user explicitly asks to convert SQL to "
        "PySpark code for a file. Pass the complete contents of the SQL file "
        "in sql_code. Returns the converted PySpark code."
    ),
)
def convert_sql_to_pyspark(
    sql_code: str,
    filename: str = "query.sql",
    question: str = "Convert this SQL to PySpark code",
) -> str:
    """Convert a SQL file's contents to PySpark code via the DARTS service."""
    if not sql_code or not sql_code.strip():
        return "Error: 'sql_code' is empty. Provide the full contents of the SQL file to convert."

    file_bytes = sql_code.encode("utf-8")

    try:
        zip_bytes, result_filename, run_id = run_darts_conversion(
            file_bytes, filename, question, caller="mcp:convert_sql_to_pyspark"
        )
    except DartsError as exc:
        return f"Error: DARTS conversion failed: {exc}"

    # Unpack the result ZIP and return all files as text
    parts = []
    try:
        with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
            for name in zf.namelist():
                if name.endswith("/"):  # directory entry
                    continue
                data = zf.read(name)
                try:
                    text = data.decode("utf-8")
                except UnicodeDecodeError:
                    parts.append(
                        f"### {name} (binary, base64-encoded)\n"
                        f"{base64.b64encode(data).decode('utf-8')}"
                    )
                    continue
                parts.append(f"### {name}\n{text}")
    except zipfile.BadZipFile:
        return f"Error: upstream result '{result_filename}' is not a valid ZIP."

    if not parts:
        return f"Error: result ZIP '{result_filename}' was empty (run_id={run_id})."

    return "\n\n".join(parts)


# ---------------------------------------------------------------------------
# Combined application: MCP server at /mcp, Flask app for everything else
# ---------------------------------------------------------------------------
app = mcp.streamable_http_app()            # serves /mcp (Streamable HTTP)
# Genie Code's browser client calls /mcp from the workspace origin, so the
# app must allow that origin via CORS (per the Genie Code MCP docs).
app.add_middleware(
    CORSMiddleware,
    allow_origins=["https://dbc-3981c492-4f9a.cloud.databricks.com"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.mount("/", WSGIMiddleware(flask_app))  # serves /health and /invocations

# Probe the audit path at startup so any failure is visible in the app logs.
audit_selftest()


# ---------------------------------------------------------------------------
# Local dev entry point
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    import uvicorn

    port = int(os.environ.get("DATABRICKS_APP_PORT", os.environ.get("PORT", "5000")))
    uvicorn.run(app, host="0.0.0.0", port=port, log_level="info")
