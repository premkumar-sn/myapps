"""DARTS MCP mock: exposes the DARTS mock REST API as MCP tools.

Stand-in for the real DARTS MCP server until the DARTS team ships it. Deploy as its own
Databricks App (mcp-darts-mock). The custom agent talks to it over MCP; when real DARTS MCP
is available, point the agent's DARTS_MCP_URL at it instead and delete this app.

Tools (Code to Code only for the POC):
  darts_code_to_code_submit(instructions, file_name, file_content[, operation_type, run_id]) -> run (run_id, status, ...)
  darts_get_run_status(run_id)                                     -> run status
  darts_get_run_result(run_id)                                     -> {files: [{path, content}], zip_b64}
"""
from __future__ import annotations

import base64
import io
import os
import zipfile

import anyio
from mcp.server.fastmcp import FastMCP

from darts_agent.config import Settings, get_logger
from darts_agent.darts_client import DartsClient, DartsError

log = get_logger("darts_mcp_mock")

# The mock wraps the REST API directly (no UC connection needed).
settings = Settings(
    darts_transport=os.getenv("DARTS_TRANSPORT", "direct"),
    darts_base_url=os.getenv("DARTS_BASE_URL", "https://mockapi-3gez.onrender.com/api/v1"),
)
rest = DartsClient.from_settings(settings)

mcp = FastMCP(
    "darts",
    instructions="DARTS code generation tools (mock). Code to Code: submit, poll status, fetch result.",
    host="0.0.0.0",
    port=int(os.getenv("DATABRICKS_APP_PORT", "8000")),
    stateless_http=True,
)


def _safe(fn, *args):
    try:
        return fn(*args)
    except DartsError as exc:
        return {"error": str(exc), "status_code": exc.status_code, "run_id": exc.run_id}


@mcp.tool()
async def darts_code_to_code_submit(
    instructions: str,
    file_name: str = "",
    file_content: str = "",
    operation_type: str = "CODE_TRANSFORM",
    run_id: str = "",
) -> dict:
    """DARTS Code to Code: submit source code plus transformation instructions.
    run_id "0" or empty = new run (file required); an existing run_id = follow-up on that run (file optional).
    Returns the run (run_id, status ACCEPTED). Poll darts_get_run_status until COMPLETED or FAILED."""
    return await anyio.to_thread.run_sync(
        _safe, rest.submit, instructions, file_name or "input.sql", file_content, operation_type, run_id or None
    )


@mcp.tool()
async def darts_get_run_status(run_id: str) -> dict:
    """Get status of a DARTS run: ACCEPTED | PROCESSING | COMPLETED | FAILED | CANCELLED, with progress."""
    return await anyio.to_thread.run_sync(_safe, rest.get_status, run_id)


@mcp.tool()
async def darts_get_run_result(run_id: str) -> dict:
    """Get the generated artifacts of a COMPLETED run as text files (and the original zip, base64)."""

    def _result():
        data = rest.get_result(run_id)
        files = []
        with zipfile.ZipFile(io.BytesIO(data)) as z:
            for n in z.namelist():
                if not n.endswith("/"):
                    files.append({"path": n, "content": z.read(n).decode("utf-8", errors="replace")})
        return {"run_id": run_id, "files": files, "zip_b64": base64.b64encode(data).decode()}

    return await anyio.to_thread.run_sync(_safe, _result)


def main() -> None:
    import uvicorn
    from starlette.middleware.cors import CORSMiddleware

    app = mcp.streamable_http_app()
    app.add_middleware(CORSMiddleware, allow_origin_regex=os.getenv("CORS_ORIGIN_REGEX", r"https://.*"),
                       allow_credentials=True, allow_methods=["GET", "POST", "DELETE", "OPTIONS"],
                       allow_headers=["*"], expose_headers=["mcp-session-id", "mcp-protocol-version"])
    log.info(f"starting DARTS MCP mock on :{mcp.settings.port}/mcp -> {settings.darts_base_url} (CORS enabled)")
    uvicorn.run(app, host="0.0.0.0", port=mcp.settings.port, log_level="info")


if __name__ == "__main__":
    main()
