"""Settings and logging for the DARTS conversion agent.

Everything that will change when the DARTS team ships the real API lives here and is read
from environment variables (set in app.yaml), so switching is a config change, not a code change:
  DARTS_BASE_URL  -> real DARTS REST API      DARTS_MCP_URL -> real DARTS MCP server
"""
from __future__ import annotations

import json
import logging
import os
import sys
from dataclasses import dataclass, field


def _env_value(name: str) -> str | None:
    """Env var value, or None if unset, empty or still an app.yaml placeholder like "<sql-warehouse-id>"."""
    value = (os.getenv(name) or "").strip()
    return None if not value or (value.startswith("<") and value.endswith(">")) else value


def _env_bool(name: str, default: str) -> bool:
    return os.getenv(name, default).strip().lower() in ("1", "true", "yes", "on")


@dataclass(frozen=True)
class Settings:
    # mcp (default, target design) | proxy (UC connection, REST) | direct (REST) | fake (offline)
    darts_transport: str = field(default_factory=lambda: os.getenv("DARTS_TRANSPORT", "mcp"))
    darts_connection: str = field(default_factory=lambda: os.getenv("DARTS_CONNECTION", "darts_conn"))
    # DARTS REST API base URL. Replace with the real DARTS URL when available.
    darts_base_url: str = field(
        default_factory=lambda: os.getenv("DARTS_BASE_URL", "https://mockapi-3gez.onrender.com/api/v1")
    )
    # "mcp" transport: URL of the DARTS MCP server (the mock App today, real DARTS MCP later)
    darts_mcp_url: str | None = field(default_factory=lambda: os.getenv("DARTS_MCP_URL"))
    darts_mcp_auth: str = field(default_factory=lambda: os.getenv("DARTS_MCP_AUTH", "databricks"))  # or "none"
    darts_api_key: str | None = field(default_factory=lambda: os.getenv("DARTS_API_KEY"))
    # Sent to DARTS as the "operation-type" form field (empty = don't send).
    operation_type: str = field(default_factory=lambda: os.getenv("DARTS_OPERATION_TYPE", "CODE_TRANSFORM"))
    # Session flow: follow-ups carry the session's run_id. A new session's first query sends
    # DARTS_NEW_RUN_ID; empty (default) = leave the field out so DARTS assigns a new run_id.
    # (The mock uses any run_id it is given as the run's id, so sending "0" creates a run named "0".)
    send_run_id: bool = field(default_factory=lambda: _env_bool("DARTS_SEND_RUN_ID", "true"))
    new_run_id: str = field(default_factory=lambda: os.getenv("DARTS_NEW_RUN_ID", "").strip())
    run_id_field: str = field(default_factory=lambda: os.getenv("DARTS_RUN_ID_FIELD", "run_id"))
    # Follow-ups (session already has a run) send no file. Today's mock requires a file on every
    # POST, so this stays "true" (re-send the earlier source) until the API accepts a POST without one.
    followup_send_file: bool = field(default_factory=lambda: _env_bool("DARTS_FOLLOWUP_SEND_FILE", "true"))
    # get_status field that says whether a result file is available (missing = true).
    download_file_field: str = field(default_factory=lambda: os.getenv("DARTS_DOWNLOAD_FILE_FIELD", "DownloadFile"))
    llm_endpoint: str | None = field(default_factory=lambda: os.getenv("LLM_ENDPOINT"))

    # Task 2 post-processing: Unity Catalog Volume for run artifacts (empty = don't store).
    volume_path: str = field(
        default_factory=lambda: os.getenv("DARTS_VOLUME_PATH", "/Volumes/workspace/default/darts_artifacts")
    )
    # Audit tables (Delta), written through a SQL warehouse. No warehouse id = audit disabled.
    audit_enabled: bool = field(default_factory=lambda: _env_bool("DARTS_AUDIT_ENABLED", "true"))
    warehouse_id: str | None = field(default_factory=lambda: _env_value("DATABRICKS_WAREHOUSE_ID"))
    audit_table: str = field(
        default_factory=lambda: os.getenv("DARTS_AUDIT_TABLE", "workspace.darts.conversion_audit_log")
    )
    audit_history_table: str = field(
        default_factory=lambda: os.getenv("DARTS_AUDIT_HISTORY_TABLE", "workspace.darts.conversion_audit_log_history")
    )
    # Public URL of this App, used for the zip download link (auto-detected from the request if empty).
    public_url: str | None = field(default_factory=lambda: os.getenv("APP_PUBLIC_URL") or None)

    poll_interval_s: float = field(default_factory=lambda: float(os.getenv("DARTS_POLL_INTERVAL_S", "3")))
    run_timeout_s: float = field(default_factory=lambda: float(os.getenv("DARTS_RUN_TIMEOUT_S", "300")))
    # How long one convert_code call waits before returning "processing" with the run_id.
    tool_wait_s: float = field(default_factory=lambda: float(os.getenv("DARTS_TOOL_WAIT_S", "120")))
    # Render free tier sleeps; the first call returns 503 for ~30-60 s while it wakes up.
    startup_retry_s: float = field(default_factory=lambda: float(os.getenv("DARTS_STARTUP_RETRY_S", "90")))


class JsonFormatter(logging.Formatter):
    """One JSON object per line, so App logs are easy to search."""

    def format(self, record: logging.LogRecord) -> str:
        payload = {"ts": self.formatTime(record), "level": record.levelname, "logger": record.name, "msg": record.getMessage()}
        for key in ("run_id", "thread_id", "node", "status", "duration_ms"):
            if hasattr(record, key):
                payload[key] = getattr(record, key)
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return json.dumps(payload)


def get_logger(name: str) -> logging.Logger:
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(JsonFormatter())
        logger.addHandler(handler)
        logger.setLevel(os.getenv("LOG_LEVEL", "INFO"))
        logger.propagate = False
    return logger
