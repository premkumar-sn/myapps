"""MCP server exposing the DARTS conversion agent to Genie Code.

Deploy as a Databricks App (see app.yaml). Genie Code connects to https://<app-url>/mcp
over Streamable HTTP. Genie Code decides whether to call `convert_code` based on the
tool description below, so keep it precise: it is the first routing layer.

One tool only: `convert_code`. Genie Code passes the chat_session_id; the agent looks up the
session's DARTS run_id in the Delta session table (none -> new run, no run_id sent; found -> follow-up
on that run), submits, polls until COMPLETED or FAILED, and returns one curated response. If DARTS is
still running after DARTS_TOOL_WAIT_S it returns "processing"; calling again with resume_run_id
picks the run up.

The converted code comes back in the chat, with a link to download the result zip from
GET /download/<run_id>/<request_id> (served from the Unity Catalog Volume). Nothing is saved to
workspace folders.
"""
from __future__ import annotations

import os
import re

import anyio
from mcp.server.fastmcp import Context, FastMCP
from starlette.requests import Request
from starlette.responses import PlainTextResponse, Response

from .audit import AuditLogger
from .config import Settings, get_logger
from .graph import build_graph, run_conversion
from .postprocess import ZIP_NAME, VolumeStore

log = get_logger(__name__)
settings = Settings()

RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$")

mcp = FastMCP(
    "darts-code-conversion",
    instructions=(
        "Converts existing code between languages using DARTS (Code to Code). "
        "Only use for conversion/translation/migration of existing code, e.g. SQL to PySpark."
    ),
    host="0.0.0.0",
    port=int(os.getenv("DATABRICKS_APP_PORT", "8000")),
    stateless_http=True,  # no sticky sessions needed behind the Apps proxy
)

_graph = None
_store: VolumeStore | None | bool = False  # False = not created yet
_audit: AuditLogger | None = None


def artifact_store() -> VolumeStore | None:
    global _store
    if _store is False:
        _store = VolumeStore(settings.volume_path) if settings.volume_path else None
    return _store


def graph():
    global _graph, _audit
    if _graph is None:
        _audit = AuditLogger(settings)
        _graph = build_graph(settings=settings, store=artifact_store(), audit=_audit)
    return _graph


def _request_meta(ctx: Context | None) -> tuple[str | None, str | None]:
    """(caller, base URL of this App) from the HTTP request behind the tool call."""
    req = None
    try:
        req = getattr(ctx.request_context, "request", None) if ctx is not None else None
    except Exception:  # noqa: BLE001 - no request context (e.g. called in-process)
        req = None
    headers = getattr(req, "headers", None) or {}
    # Databricks Apps forward the signed-in user's identity in these headers.
    caller = (headers.get("x-forwarded-email") or headers.get("x-forwarded-preferred-username")
              or headers.get("x-forwarded-user"))
    base = settings.public_url
    if not base and headers.get("x-forwarded-host"):
        base = f"https://{headers['x-forwarded-host']}"
    if not base and req is not None:
        base = str(req.base_url).rstrip("/")
    return caller, base


def normalize_session_id(value: str | int | None) -> str | None:
    """Genie Code thread id -> session key. Accepts a number or a string; None if empty/unusable."""
    if value is None or isinstance(value, bool):
        return None
    sid = str(value).strip().strip('"').strip("'")
    if not sid or len(sid) > 128 or sid.lower() in ("none", "null", "unknown", "n/a"):
        return None
    return sid


@mcp.tool()
async def convert_code(
    request: str,
    chat_session_id: str | int,
    source_code: str = "",
    source_path: str = "",
    source_language: str = "",
    target_language: str = "",
    resume_run_id: str = "",
    ctx: Context = None,  # injected by FastMCP; plain `Context` annotation so it is detected and hidden
) -> dict:
    """Convert EXISTING code from one language or dialect to another using DARTS, and apply
    follow-up changes to code converted earlier in the same chat.

    Use ONLY when the user asks to convert, translate, migrate or rewrite existing code into
    another language (e.g. "convert this SQL to PySpark", "migrate this T-SQL to Databricks"),
    or asks for changes to code this tool converted earlier in the chat (e.g. "now use window
    functions", "rename the columns to snake_case"). Do NOT use for explaining code, debugging,
    writing new code from scratch, documentation, or data questions.

    chat_session_id is REQUIRED: pass YOUR CURRENT GENIE CODE THREAD ID (the id of this chat
    thread, e.g. "174478305916692"), unchanged, on every call in this thread. The agent uses it to
    find the DARTS run of this chat, so follow-up changes continue the same run.

    Args:
        request: The user's request in their own words.
        chat_session_id: Your current Genie Code thread id. Same value for every call in this thread.
        source_code: The code to convert (full SQL or file content). Omit for follow-up changes.
        source_path: Path to the code file, e.g. /Workspace/Users/me/query.sql or /Volumes/cat/sch/vol/query.sql.
        source_language: Source language if known, e.g. "sql", "tsql". Optional.
        target_language: Target language if known, e.g. "pyspark". Optional (default: detected, else pyspark).
        resume_run_id: Only if a previous call returned status "processing": its run_id, to fetch the result.

    Returns: status (completed | processing | declined | failed), chat_session_id, run_id, the DARTS
    status response, generated files with their content and syntax check, a download link for the
    result zip, and a message to show the user. Show the message (including the download link).
    """
    caller, base_url = _request_meta(ctx)
    inputs = {
        "request": request,
        "source_code": source_code,
        "source_path": source_path,
        "source_language": source_language or None,
        "target_language": target_language or None,
        "resume_run_id": resume_run_id.strip(),
        "caller": caller,
        "download_base_url": base_url,
    }
    sid = normalize_session_id(chat_session_id)
    inputs["session_id_source"] = "genie_thread_id" if sid else "generated"
    if not sid:
        log.warning("convert_code called without a Genie thread id; a new chat_session_id will be generated, "
                    "so follow-ups in this chat cannot find the run")
    log.info("convert_code called", extra={"thread_id": sid or "new", "run_id": resume_run_id or None})
    # The graph is synchronous (HTTP polling); run it off the event loop.
    return await anyio.to_thread.run_sync(lambda: run_conversion(graph(), inputs, sid))


@mcp.custom_route("/download/{run_id}/{turn_id}", methods=["GET"])
async def download_zip(request: Request) -> Response:
    """Download the result zip of one turn of a run from the Unity Catalog Volume."""
    run_id = request.path_params.get("run_id", "")
    turn_id = request.path_params.get("turn_id", "")
    if not (RUN_ID_RE.match(run_id) and RUN_ID_RE.match(turn_id)):
        return PlainTextResponse("Invalid run id", status_code=400)
    store = artifact_store()
    if store is None:
        return PlainTextResponse("Result storage is not configured (DARTS_VOLUME_PATH)", status_code=404)
    try:
        data = await anyio.to_thread.run_sync(store.read, store.path(run_id, turn_id, ZIP_NAME))
    except Exception:  # noqa: BLE001
        log.warning(f"download: no zip for run {run_id} turn {turn_id}", extra={"run_id": run_id})
        return PlainTextResponse("Result not found", status_code=404)
    return Response(data, media_type="application/zip",
                    headers={"Content-Disposition": f'attachment; filename="darts_{run_id}_{turn_id[:8]}.zip"'})


def build_app():
    """Streamable-HTTP ASGI app with CORS.

    Genie Code (and the Connectors "Add MCP server" check) call the App from the browser on the
    workspace origin (https://dbc-....cloud.databricks.com). Browsers send a CORS preflight
    (OPTIONS /mcp) first; without CORS handling the server answers 405 and Genie Code reports
    "MCP server could not be added".
    """
    from starlette.middleware.cors import CORSMiddleware

    app = mcp.streamable_http_app()  # includes the /download custom route
    app.add_middleware(
        CORSMiddleware,
        allow_origin_regex=os.getenv(
            "CORS_ORIGIN_REGEX",
            r"https://([a-z0-9-]+\.)*(cloud\.databricks\.com|azuredatabricks\.net|gcp\.databricks\.com|databricksapps\.com)",
        ),
        allow_credentials=True,
        allow_methods=["GET", "POST", "DELETE", "OPTIONS"],
        allow_headers=["*"],
        expose_headers=["mcp-session-id", "mcp-protocol-version"],
        max_age=600,
    )
    return app


def main() -> None:
    import uvicorn

    log.info(f"starting MCP server on :{mcp.settings.port}{mcp.settings.streamable_http_path} (CORS enabled)")
    uvicorn.run(build_app(), host="0.0.0.0", port=mcp.settings.port, log_level="info")


if __name__ == "__main__":
    main()
