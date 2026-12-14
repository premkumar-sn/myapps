"""Audit logging to Delta tables (see sql/02_create_audit_tables.sql), and session lookup.

  workspace.darts.conversion_audit_log           one row per chat session: its run_id (set once, by the first
                                                 query, never overwritten), latest status and
                                                 get_status response. Read at the start of every turn to
                                                 find the session's run_id (none -> new run, no run_id sent).
  workspace.darts.conversion_audit_log_history   one row per event: SUBMITTED, then COMPLETED / FAILED /
                                                 PROCESSING / DECLINED, with the get_status response and
                                                 the curated result JSON

Statements go through a SQL warehouse (Statement Execution API) because a Databricks App has no
Spark session. History rows are written in the background; the session row and the lookup run
immediately, because the next turn depends on them. A failed statement is logged and never fails
a conversion (the agent then falls back to its in-memory session state).
"""
from __future__ import annotations

import json
import re
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any, Callable

from .config import Settings, get_logger

log = get_logger(__name__)

# (sql, {name: (value, type)}) -> result rows (list of rows; [] or None for statements without a result)
Executor = Callable[[str, dict[str, tuple[Any, str]]], Any]

_TABLE_RE = re.compile(r"^[A-Za-z0-9_`]+(\.[A-Za-z0-9_`]+){0,2}$")


def to_timestamp(value: Any) -> str | None:
    """ISO-8601 (any precision, 'Z' or offset) -> 'YYYY-MM-DD HH:MM:SS.ffffff' in UTC, or None."""
    if not value:
        return None
    try:
        if isinstance(value, datetime):
            dt = value
        else:
            s = str(value).strip().replace("Z", "+00:00")
            s = re.sub(r"\.(\d+)", lambda m: "." + (m.group(1) + "000000")[:6], s, count=1)
            dt = datetime.fromisoformat(s)
        if dt.tzinfo:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt.strftime("%Y-%m-%d %H:%M:%S.%f")
    except (TypeError, ValueError):
        log.warning(f"could not parse timestamp {value!r}")
        return None


def _json(obj: Any) -> str | None:
    return json.dumps(obj, default=str) if obj else None


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def sql_warehouse_executor(warehouse_id: str, workspace_client: Any = None) -> Executor:
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.sql import StatementParameterListItem, StatementState

    w = workspace_client or WorkspaceClient()

    def run(sql: str, params: dict[str, tuple[Any, str]]) -> list:
        resp = w.statement_execution.execute_statement(
            statement=sql,
            warehouse_id=warehouse_id,
            parameters=[
                StatementParameterListItem(name=k, value=None if v is None else str(v), type=t)
                for k, (v, t) in params.items()
            ],
            wait_timeout="30s",
        )
        state = resp.status.state if resp.status else None
        if state in (StatementState.PENDING, StatementState.RUNNING):
            log.warning(f"audit statement still {state.value} after 30 s; it keeps running in the warehouse")
            return []
        if state != StatementState.SUCCEEDED:
            msg = resp.status.error.message if resp.status and resp.status.error else ""
            raise RuntimeError(f"audit statement {state}: {msg}")
        return (resp.result.data_array or []) if resp.result else []

    return run


class AuditLogger:
    def __init__(self, settings: Settings | None = None, executor: Executor | None = None, background: bool = True):
        self.s = settings or Settings()
        for t in (self.s.audit_table, self.s.audit_history_table):
            if not _TABLE_RE.match(t):
                raise ValueError(f"invalid table name {t!r}")
        self._executor = executor
        self.enabled = self.s.audit_enabled and (executor is not None or bool(self.s.warehouse_id))
        # One worker keeps writes in order without slowing the tool call down.
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="audit") if background else None
        if not self.enabled:
            log.info("audit logging disabled (set DATABRICKS_WAREHOUSE_ID to enable)")

    def _exec(self, sql: str, params: dict[str, tuple[Any, str]], wait: bool = False) -> Any:
        """Run a statement; wait=True blocks and returns its rows (None if it failed)."""

        def go():
            try:
                if self._executor is None:
                    self._executor = sql_warehouse_executor(self.s.warehouse_id)
                return self._executor(sql, params)
            except Exception:  # noqa: BLE001 - auditing must never break a conversion
                log.exception("audit statement failed")
                return None

        if self._pool:
            fut = self._pool.submit(go)  # same queue, so earlier writes land first
            return fut.result() if wait else None
        return go()

    def lookup_run_id(self, genie_session_id: str | None) -> str | None:
        """run_id stored for this chat session in the session table, or None (no record / disabled / error)."""
        if not self.enabled or not genie_session_id:
            return None
        rows = self._exec(
            f"SELECT run_id FROM {self.s.audit_table} WHERE genie_session_id = :genie_session_id "
            "AND run_id IS NOT NULL AND run_id NOT IN ('', '0') ORDER BY updated_at DESC LIMIT 1",
            {"genie_session_id": (genie_session_id, "STRING")},
            wait=True,
        )
        if rows:
            first = rows[0]
            value = first[0] if isinstance(first, (list, tuple)) else first
            return str(value) if value not in (None, "") else None
        return None

    def flush(self) -> None:
        """Wait for queued writes (tests, notebooks)."""
        if self._pool:
            self._pool.submit(lambda: None).result()

    def log_event(
        self,
        *,
        genie_session_id: str | None,
        request_id: str | None,
        run_id: str | None,
        caller: str | None,
        instruction: str | None,
        status: str,
        event_type: str,
        submitted_at: Any = None,
        completed_at: Any = None,
        result: dict | None = None,
        error_message: str | None = None,
        status_response: dict | None = None,
    ) -> None:
        if not self.enabled:
            return
        sql = (
            f"INSERT INTO {self.s.audit_history_table} (event_id, genie_session_id, run_id, caller, instruction, "
            "status, event_type, submitted_at, completed_at, result, error_message, created_at, request_id, "
            "status_response) "
            "VALUES (:event_id, :genie_session_id, :run_id, :caller, :instruction, :status, :event_type, "
            ":submitted_at, :completed_at, :result, :error_message, current_timestamp(), :request_id, "
            ":status_response)"
        )
        self._exec(sql, {
            "event_id": (str(uuid.uuid4()), "STRING"),
            "genie_session_id": (genie_session_id, "STRING"),
            "run_id": (run_id or None, "STRING"),
            "caller": (caller, "STRING"),
            "instruction": (instruction, "STRING"),
            "status": (status, "STRING"),
            "event_type": (event_type, "STRING"),
            "submitted_at": (to_timestamp(submitted_at), "TIMESTAMP"),
            "completed_at": (to_timestamp(completed_at), "TIMESTAMP"),
            "result": (_json(result), "STRING"),
            "error_message": (error_message or None, "STRING"),
            "request_id": (request_id, "STRING"),
            "status_response": (_json(status_response), "STRING"),
        })

    def upsert_session(
        self,
        *,
        genie_session_id: str | None,
        request_id: str | None,
        run_id: str | None,
        caller: str | None,
        status: str,
        submitted_at: Any = None,
        completed_at: Any = None,
        status_response: dict | None = None,
    ) -> None:
        """Insert/update the session row. Runs immediately (the next turn looks the run_id up here).
        The row's run_id is kept once set, so every query in the chat uses the first run_id."""
        if not self.enabled or not genie_session_id:
            return
        sql = (
            f"MERGE INTO {self.s.audit_table} t USING (SELECT :genie_session_id AS genie_session_id, "
            ":run_id AS run_id, :caller AS caller, :status AS status, :submitted_at AS last_submitted_at, "
            ":completed_at AS last_completed_at, :request_id AS request_id, :status_response AS status_response) s "
            "ON t.genie_session_id = s.genie_session_id "
            "WHEN MATCHED THEN UPDATE SET run_id = CASE WHEN t.run_id IS NULL OR t.run_id IN ('', '0') "
            "THEN coalesce(s.run_id, t.run_id) ELSE t.run_id END, caller = coalesce(s.caller, t.caller), "
            "status = s.status, last_submitted_at = coalesce(s.last_submitted_at, t.last_submitted_at), "
            "last_completed_at = coalesce(s.last_completed_at, t.last_completed_at), "
            "request_id = s.request_id, status_response = coalesce(s.status_response, t.status_response), "
            "updated_at = current_timestamp() "
            "WHEN NOT MATCHED THEN INSERT (genie_session_id, run_id, caller, status, last_submitted_at, "
            "last_completed_at, created_at, updated_at, request_id, status_response) VALUES (s.genie_session_id, s.run_id, "
            "s.caller, s.status, s.last_submitted_at, s.last_completed_at, current_timestamp(), current_timestamp(), "
            "s.request_id, s.status_response)"
        )
        self._exec(sql, {
            "genie_session_id": (genie_session_id, "STRING"),
            "run_id": (run_id or None, "STRING"),
            "caller": (caller, "STRING"),
            "status": (status, "STRING"),
            "submitted_at": (to_timestamp(submitted_at), "TIMESTAMP"),
            "completed_at": (to_timestamp(completed_at), "TIMESTAMP"),
            "request_id": (request_id, "STRING"),
            "status_response": (_json(status_response), "STRING"),
        }, wait=True)
