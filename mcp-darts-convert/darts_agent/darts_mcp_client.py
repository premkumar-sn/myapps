"""DARTS over MCP: the agent calls DARTS tools on an MCP server.

Today that server is the DARTS MCP mock (darts_mcp_mock/, a Databricks App wrapping the mock
REST API). When the DARTS team ships real MCP, point DARTS_MCP_URL at it; tool names are
configurable in case theirs differ.
"""
from __future__ import annotations

import asyncio
import base64
import json
import os
import threading
from typing import Any

from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client

from .config import Settings, get_logger
from .darts_client import DartsClient, DartsError, check_new_run_id

log = get_logger(__name__)

TOOL_SUBMIT = os.getenv("DARTS_TOOL_SUBMIT", "darts_code_to_code_submit")
TOOL_STATUS = os.getenv("DARTS_TOOL_STATUS", "darts_get_run_status")
TOOL_RESULT = os.getenv("DARTS_TOOL_RESULT", "darts_get_run_result")


def _run(coro):
    """Run a coroutine from sync code, also when an event loop is already running (notebooks)."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    box: dict[str, Any] = {}

    def worker():
        try:
            box["v"] = asyncio.run(coro)
        except BaseException as exc:  # noqa: BLE001
            box["e"] = exc

    t = threading.Thread(target=worker)
    t.start()
    t.join()
    if "e" in box:
        raise box["e"]
    return box["v"]


class DartsMcpClient(DartsClient):
    """Same interface as DartsClient (submit / get_status / wait / get_result / convert), over MCP."""

    def __init__(self, url: str, settings: Settings | None = None, headers_fn=None, sleep=None):
        super().__init__(transport=None, settings=settings, **({"sleep": sleep} if sleep else {}))
        self.url = url
        self.headers_fn = headers_fn or (lambda: {})

    @classmethod
    def from_env(cls, settings: Settings | None = None) -> "DartsMcpClient":
        s = settings or Settings()
        url = s.darts_mcp_url
        if not url:
            raise DartsError("DARTS_MCP_URL is not set")
        headers_fn = None
        if s.darts_mcp_auth == "databricks":
            # Databricks Apps only accept Databricks OAuth tokens; use this app's/the user's identity.
            from databricks.sdk import WorkspaceClient

            w = WorkspaceClient()
            headers_fn = w.config.authenticate
        return cls(url, s, headers_fn)

    async def _acall(self, tool: str, args: dict) -> dict:
        async with streamablehttp_client(self.url, headers=self.headers_fn()) as (read, write, _):
            async with ClientSession(read, write) as session:
                await session.initialize()
                res = await session.call_tool(tool, args)
        if res.isError:
            raise DartsError(f"DARTS MCP tool {tool} failed: {res.content[0].text if res.content else ''}")
        data = res.structuredContent
        if not data:  # fall back to the text block
            data = json.loads(res.content[0].text)
        if isinstance(data, dict) and "result" in data and len(data) == 1:
            data = data["result"]
        if isinstance(data, dict) and data.get("error"):
            raise DartsError(data["error"], status_code=data.get("status_code"), run_id=data.get("run_id"))
        return data

    def _call_tool(self, tool: str, args: dict) -> dict:
        log.info(f"MCP call {tool}", extra={"run_id": args.get("run_id")})
        return _run(self._acall(tool, args))

    def submit(
        self,
        instructions: str,
        file_name: str,
        file_content: str | bytes | None,
        operation_type: str | None = None,
        run_id: str | None = None,
    ) -> dict[str, Any]:
        content = file_content.decode() if isinstance(file_content, bytes) else (file_content or "")
        if not content and run_id in (None, "", "0"):
            raise DartsError("Source file is empty")
        args = {"instructions": instructions, "file_name": file_name, "file_content": content}
        op = self.s.operation_type if operation_type is None else operation_type
        if op:
            args["operation_type"] = op
        follow_up = run_id not in (None, "", "0")
        rid = str(run_id) if follow_up else self.s.new_run_id
        if self.s.send_run_id and rid:
            args["run_id"] = rid
        run = self._call_tool(TOOL_SUBMIT, args)
        check_new_run_id(run, follow_up)
        log.info("DARTS run submitted (MCP)", extra={"run_id": run.get("run_id"), "status": run.get("status")})
        return run

    def get_status(self, run_id: str) -> dict[str, Any]:
        return self._call_tool(TOOL_STATUS, {"run_id": run_id})

    def get_result(self, run_id: str) -> bytes:
        data = self._call_tool(TOOL_RESULT, {"run_id": run_id})
        if data.get("zip_b64"):
            return base64.b64decode(data["zip_b64"])
        # Rebuild a zip from text files if the server only returns files
        import io
        import zipfile

        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as z:
            for f in data.get("files", []):
                z.writestr(f["path"], f["content"])
        return buf.getvalue()
