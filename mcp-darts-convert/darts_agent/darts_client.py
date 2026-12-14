"""Client for the DARTS runs API (Code to Code).

Contract observed on the mock API (2026-11-30):
  POST /runs                 multipart/form-data: instructions (text), file (non-empty file)
                             -> 202 {"run_id", "status": "ACCEPTED", "progress_percentage", "message", ...}
                             (JSON bodies are rejected with 415)
  GET  /runs/{run_id}        -> 200 {"status": ACCEPTED|PROCESSING|COMPLETED|..., "progress_percentage", "message", ...}
                             unknown id -> 404 {"error": "..."}
  GET  /runs/{run_id}/result -> 200 application/zip (e.g. transformed_script.py)

Paths here are relative to the API base (".../api/v1"), so the same client works
with a direct base URL or with a Unity Catalog connection whose base_path is /api/v1.
"""
from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, Protocol

import httpx

from .config import Settings, get_logger

log = get_logger(__name__)

TERMINAL_OK = {"COMPLETED", "SUCCEEDED"}
TERMINAL_FAIL = {"FAILED", "CANCELLED", "CANCELED", "ERROR"}
RETRYABLE_STATUS = {502, 503, 504}



def check_new_run_id(body: dict, follow_up: bool) -> None:
    """A run_id of "0" or none at all can't identify a run; storing it would tie every chat to run "0"."""
    rid = str(body.get("run_id") or "").strip()
    if rid in ("", "0"):
        raise DartsError(f"DARTS returned run_id {rid or 'none'!r} for a {'follow-up' if follow_up else 'new'} "
                         "submission; expected a real run id (check DARTS_NEW_RUN_ID / DARTS_RUN_ID_FIELD)")

class DartsError(RuntimeError):
    def __init__(self, message: str, *, status_code: int | None = None, run_id: str | None = None):
        super().__init__(message)
        self.status_code = status_code
        self.run_id = run_id


class Transport(Protocol):
    def request(self, method: str, path: str, **kwargs: Any) -> httpx.Response: ...


class DirectTransport:
    """Calls DARTS directly. Fallback if the UC proxy can't carry multipart uploads."""

    def __init__(self, base_url: str, api_key: str | None = None, client: httpx.Client | None = None):
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.client = client or httpx.Client(timeout=60)

    def request(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        headers = dict(kwargs.pop("headers", {}) or {})
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        return self.client.request(method, f"{self.base_url}{path}", headers=headers, **kwargs)


class UCProxyTransport:
    """Route calls through the Unity Catalog HTTP connection proxy.

    Databricks authenticates the caller (App service principal) and injects the DARTS
    credentials stored in the connection, so no DARTS secret lives in this code.
    """

    def __init__(self, connection: str, workspace_client: Any = None, client: httpx.Client | None = None):
        from databricks.sdk import WorkspaceClient  # imported lazily so tests don't need workspace auth

        self.w = workspace_client or WorkspaceClient()
        self.base_url = f"{self.w.config.host.rstrip('/')}/api/2.0/unity-catalog/connections/{connection}/proxy"
        self.client = client or httpx.Client(timeout=60)

    def request(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        headers = dict(kwargs.pop("headers", {}) or {})
        headers.update(self.w.config.authenticate())  # fresh OAuth token for the App's service principal
        return self.client.request(method, f"{self.base_url}{path}", headers=headers, **kwargs)


def download_available(status: dict[str, Any], field_name: str = "DownloadFile") -> bool:
    """Value of the get_status DownloadFile flag (any casing / snake_case). Missing = True."""
    wanted = {field_name.lower(), "downloadfile", "download_file"}
    for key, value in status.items():
        if key.lower() in wanted:
            if isinstance(value, str):
                return value.strip().lower() not in ("false", "0", "no", "")
            return bool(value)
    return True


@dataclass
class RunResult:
    run_id: str
    status: dict[str, Any]
    zip_bytes: bytes


class DartsClient:
    def __init__(self, transport: Transport, settings: Settings | None = None, sleep=time.sleep):
        self.t = transport
        self.s = settings or Settings()
        self.sleep = sleep  # injectable for tests

    @classmethod
    def from_settings(cls, settings: Settings | None = None) -> "DartsClient":
        s = settings or Settings()
        if s.darts_transport == "mcp":
            from .darts_mcp_client import DartsMcpClient

            return DartsMcpClient.from_env(s)
        if s.darts_transport == "direct":
            return cls(DirectTransport(s.darts_base_url, s.darts_api_key), s)
        if s.darts_transport == "fake":
            # In-process stand-in for DARTS (same contract as the mock API). Use when the
            # workspace can't reach the mock, e.g. Databricks Free Edition without outbound internet.
            from .fake_darts import FakeDarts

            http = httpx.Client(transport=httpx.MockTransport(FakeDarts(cold_start_503s=0).handler))
            return cls(DirectTransport("https://fake-darts/api/v1", client=http), s)
        return cls(UCProxyTransport(s.darts_connection), s)

    # -- low level -------------------------------------------------------
    def _call(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        """HTTP call with retry for cold starts / gateway errors."""
        deadline = time.monotonic() + self.s.startup_retry_s
        attempt = 0
        while True:
            attempt += 1
            try:
                resp = self.t.request(method, path, **kwargs)
                if resp.status_code not in RETRYABLE_STATUS:
                    return resp
                reason = f"HTTP {resp.status_code}"
            except (httpx.ConnectError, httpx.ReadTimeout, httpx.RemoteProtocolError) as exc:
                reason = type(exc).__name__
            if time.monotonic() >= deadline:
                raise DartsError(f"DARTS unavailable after {attempt} attempts ({reason}) on {method} {path}")
            wait = min(2 ** attempt, 10)
            log.warning(f"DARTS not ready ({reason}); retrying in {wait}s", extra={"status": reason})
            self.sleep(wait)

    @staticmethod
    def _error_text(resp: httpx.Response) -> str:
        try:
            return resp.json().get("error") or resp.text
        except Exception:
            return resp.text

    # -- API -------------------------------------------------------------
    def submit(
        self,
        instructions: str,
        file_name: str,
        file_content: str | bytes | None,
        operation_type: str | None = None,
        run_id: str | None = None,
    ) -> dict[str, Any]:
        """POST /runs. run_id: "0"/""/None = new run; an existing run_id = follow-up on that run.
        A new run needs a file; a follow-up may be sent without one. For a new run the run_id field is
        sent only if DARTS_NEW_RUN_ID is set (default: left out, so DARTS assigns the id)."""
        content = file_content.encode() if isinstance(file_content, str) else (file_content or b"")
        follow_up = run_id not in (None, "", "0")
        if not content and not follow_up:
            raise DartsError("Source file is empty")
        fields = {"instructions": instructions}
        op = self.s.operation_type if operation_type is None else operation_type
        if op:
            fields["operation-type"] = op
        rid = str(run_id) if follow_up else self.s.new_run_id
        if self.s.send_run_id and rid:
            fields[self.s.run_id_field] = rid
        if content:
            kwargs = {"data": fields, "files": {"file": (file_name, content, "application/octet-stream")}}
        else:  # still multipart/form-data, just without a file part
            kwargs = {"files": {k: (None, v) for k, v in fields.items()}}
        resp = self._call("POST", "/runs", **kwargs)
        if resp.status_code not in (200, 201, 202):
            raise DartsError(f"Submit failed: {self._error_text(resp)}", status_code=resp.status_code, run_id=run_id)
        body = resp.json()
        check_new_run_id(body, follow_up)
        log.info("DARTS run submitted", extra={"run_id": body.get("run_id"), "status": body.get("status")})
        return body

    def get_status(self, run_id: str) -> dict[str, Any]:
        resp = self._call("GET", f"/runs/{run_id}")
        if resp.status_code != 200:
            raise DartsError(f"Status failed: {self._error_text(resp)}", status_code=resp.status_code, run_id=run_id)
        return resp.json()

    def wait(
        self, run_id: str, timeout_s: float | None = None, raise_on_timeout: bool = True, raise_on_failure: bool = True
    ) -> dict[str, Any]:
        """Poll until the run is COMPLETED or FAILED.
        raise_on_failure=False returns the FAILED status instead of raising; raise_on_timeout=False
        returns the last (still running) status when the timeout is reached."""
        timeout = self.s.run_timeout_s if timeout_s is None else timeout_s
        start = time.monotonic()
        while True:
            status = self.get_status(run_id)
            state = str(status.get("status", "")).upper()
            log.info(
                f"run {state} {status.get('progress_percentage')}% - {status.get('message')}",
                extra={"run_id": run_id, "status": state},
            )
            if state in TERMINAL_OK:
                return status
            if state in TERMINAL_FAIL:
                if not raise_on_failure:
                    return status
                raise DartsError(f"DARTS run {state}: {status.get('message')}", run_id=run_id)
            if time.monotonic() - start >= timeout:
                if not raise_on_timeout:
                    return status
                raise DartsError(f"DARTS run timed out after {timeout}s", run_id=run_id)
            self.sleep(self.s.poll_interval_s)

    def get_result(self, run_id: str) -> bytes:
        resp = self._call("GET", f"/runs/{run_id}/result")
        if resp.status_code != 200:
            raise DartsError(f"Result failed: {self._error_text(resp)}", status_code=resp.status_code, run_id=run_id)
        return resp.content

    def convert(self, instructions: str, file_name: str, file_content: str | bytes) -> RunResult:
        run = self.submit(instructions, file_name, file_content)
        run_id = run["run_id"]
        status = self.wait(run_id)
        return RunResult(run_id=run_id, status=status, zip_bytes=self.get_result(run_id))
