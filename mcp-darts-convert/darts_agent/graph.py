"""LangGraph orchestration for the DARTS conversion agent.

    START -> start -> lookup_session --(resume_run_id given)----------------------> poll_darts
                           |
                           v
                      load_source -> classify_intent --(unsupported)--> respond
         (Delta table:                          |
          run_id for chat_session_id)           v
                                    build_instructions -> submit_darts -> poll_darts
    poll_darts --(COMPLETED, DownloadFile true)--> postprocess -> respond -> END
    poll_darts --(COMPLETED, DownloadFile false / FAILED / still running)--> respond -> END
    Any node that fails sets `error` and jumps straight to `respond`.

Session flow (one DARTS run per chat session):
  * New session (no run_id stored for the chat_session_id): POST /runs without a run_id (DARTS assigns one), the
    instructions and the file. The run_id DARTS returns is the SESSION RUN ID: stored in the session
    table and sent with every later query in this chat. It is never replaced.
  * Follow-up (run_id found): POST /runs with the session run id and the instructions; no file unless the
    user attached a new one (or DARTS_FOLLOWUP_SEND_FILE=true, needed while the mock requires a file).
  * Poll get_status until COMPLETED or FAILED (or DARTS_TOOL_WAIT_S, then answer "processing";
    call again with resume_run_id to pick it up).
  * COMPLETED + DownloadFile true -> get_result, store in the Volume, extract.
    COMPLETED + DownloadFile false, or FAILED -> no get_result; the get_status response is returned.
  * The get_status response goes to both Delta tables; get_status + get_result are combined into one
    curated response for Genie Code.

The run_id lookup reads the Delta session table first and falls back to this app's in-memory
conversation state (LangGraph checkpoint per chat_session_id) if the table is unavailable.
"""
from __future__ import annotations

import operator
import posixpath
import time
import uuid
from typing import Annotated, Any, Callable, TypedDict

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph

from .audit import AuditLogger, now_iso
from .config import Settings, get_logger
from .darts_client import TERMINAL_FAIL, TERMINAL_OK, DartsClient, DartsError, download_available
from .intent import SUPPORTED_INTENTS, Intent, classify_intent
from .postprocess import FINAL_RESPONSE_NAME, METADATA_NAME, STATUS_RESPONSE_NAME, VolumeStore, postprocess

log = get_logger(__name__)

_DEFAULT = object()


class AgentState(TypedDict, total=False):
    # inputs
    request: str
    source_code: str
    source_path: str
    source_file_name: str
    source_language: str
    target_language: str
    resume_run_id: str  # run_id from an earlier "processing" answer: only poll, don't submit
    genie_session_id: str  # = chat_session_id = Genie Code thread id
    session_id_source: str  # "genie_thread_id" | "generated" | "caller"
    request_id: str
    caller: str
    download_base_url: str
    # working state
    session_run_id: str  # the chat session's run id: first run_id DARTS returned; sent on every later query
    darts_run_id: str  # run_id DARTS returned for this query (polled); equals session_run_id unless DARTS changed it
    session_run_source: str  # "delta" | "memory" | ""
    source_attached: bool  # code/file supplied in this turn
    intent: dict
    instructions: str
    run_id: str
    run_kind: str  # "new" | "follow_up" | "resume"
    run_status: dict  # latest get_status (or submit) response
    submitted_at: str
    completed_at: str
    pending: bool
    download_file: bool
    files: list[dict]
    artifacts: dict
    error: str
    answer: str
    response: dict  # structured response returned to Genie Code
    # conversation memory (appended across turns of the same thread)
    history: Annotated[list[dict], operator.add]


def _timed(name: str, fn: Callable[[AgentState], dict]) -> Callable[[AgentState], dict]:
    """Wrap a node with logging + uniform error handling."""

    def wrapper(state: AgentState) -> dict:
        t0 = time.monotonic()
        try:
            out = fn(state)
            log.info(f"node {name} ok", extra={"node": name, "duration_ms": int((time.monotonic() - t0) * 1000)})
            return out
        except DartsError as exc:
            log.error(f"node {name} DARTS error: {exc}", extra={"node": name, "run_id": exc.run_id})
            return {"error": f"DARTS error: {exc}"}
        except Exception as exc:  # noqa: BLE001 - surface any failure to the user
            log.exception(f"node {name} failed", extra={"node": name})
            return {"error": f"{name} failed: {exc}"}

    return wrapper


def _route(state: AgentState, ok: str) -> str:
    return "respond" if state.get("error") else ok


def _darts_state(status: dict | None) -> str:
    return str((status or {}).get("status", "")).upper()


def build_graph(
    client: DartsClient | None = None,
    settings: Settings | None = None,
    workspace_client: Any = None,
    intent_fn: Callable[..., Intent] = classify_intent,
    checkpointer: Any = None,
    store: VolumeStore | None | object = _DEFAULT,
    audit: AuditLogger | None = None,
):
    s = settings or Settings()
    _client: list[DartsClient | None] = [client]
    if store is _DEFAULT:
        store = VolumeStore(s.volume_path, workspace_client) if s.volume_path else None
    audit = audit or AuditLogger(s)

    def get_client() -> DartsClient:
        if _client[0] is None:
            _client[0] = DartsClient.from_settings(s)
        return _client[0]

    def audit_ids(state: AgentState) -> dict:
        return {"genie_session_id": state.get("genie_session_id"), "request_id": state.get("request_id"),
                "caller": state.get("caller")}

    def memory_run_id(state: AgentState) -> str:
        # session run id as remembered by earlier turns of this thread (all turns carry the same one)
        ids = (h.get("session_run_id") or h.get("run_id") for h in state.get("history", []))
        return next((r for r in ids if r and r != "0"), "")

    def memory_source(state: AgentState) -> dict | None:
        return next((h for h in reversed(state.get("history", [])) if h.get("source_code")), None)

    # ---------------- nodes ----------------
    def start(state: AgentState) -> dict:
        # reset per-turn outputs so a follow-up doesn't show stale results
        resume = state.get("resume_run_id") or ""
        return {"error": "", "answer": "", "response": {}, "files": [], "artifacts": {}, "pending": False,
                "run_id": resume, "run_kind": "resume" if resume else "", "run_status": {},
                "submitted_at": "", "completed_at": "", "download_file": False, "session_run_id": "",
                "session_run_source": "", "source_attached": False}

    def lookup_session(state: AgentState) -> dict:
        sid = state.get("genie_session_id")
        run_id = audit.lookup_run_id(sid)
        source = "delta" if run_id else ""
        if not run_id:
            run_id = memory_run_id(state)
            source = "memory" if run_id else ""
        log.info(f"session {sid}: {'run ' + run_id + ' (' + source + ')' if run_id else 'no run yet'}",
                 extra={"thread_id": sid, "run_id": run_id or None})
        return {"session_run_id": run_id or "", "session_run_source": source}

    def load_source(state: AgentState) -> dict:
        code, path = state.get("source_code"), state.get("source_path")
        if code:
            return {"source_attached": True, "source_file_name": state.get("source_file_name") or "input.sql"}
        if path:
            from databricks.sdk import WorkspaceClient

            w = workspace_client or WorkspaceClient()
            if path.startswith("/Volumes/"):
                code = w.files.download(path).contents.read().decode()
            else:
                code = w.workspace.download(path.removeprefix("/Workspace")).read().decode()
            return {"source_attached": True, "source_code": code, "source_file_name": posixpath.basename(path)}
        prev = memory_source(state)
        if state.get("session_run_id"):
            # follow-up without a new file: DARTS already has the run's code
            return {"source_attached": False, "source_code": prev["source_code"] if prev else "",
                    "source_file_name": (prev or {}).get("source_file_name") or "input.sql"}
        if prev:  # earlier turn had code but never reached DARTS (e.g. declined): reuse it
            return {"source_attached": False, "source_code": prev["source_code"],
                    "source_file_name": prev.get("source_file_name", "input.sql")}
        raise ValueError("No source code provided. Pass source_code or a /Workspace or /Volumes source_path.")

    def detect_intent(state: AgentState) -> dict:
        has_prev = bool(state.get("session_run_id"))
        try:
            intent = intent_fn(state["request"], state.get("source_language"), state.get("target_language"),
                               settings=s, has_previous=has_prev)
        except TypeError:  # older intent functions without has_previous
            intent = intent_fn(state["request"], state.get("source_language"), state.get("target_language"), settings=s)
        log.info(f"intent={intent.intent} {intent.source_language}->{intent.target_language} (earlier run: {has_prev})")
        return {"intent": intent.to_dict()}

    def build_instructions(state: AgentState) -> dict:
        i = state["intent"]
        prior = [h["request"] for h in state.get("history", []) if h.get("request")][-3:]
        follow_up = bool(state.get("session_run_id"))
        if follow_up and not state.get("source_attached"):
            lines = [f"Apply the following change to the {i['target_language']} code produced earlier in this run."]
        else:
            lines = [f"Convert the attached {i['source_language']} code to {i['target_language']}."]
        lines += [
            "Target platform: Databricks (Unity Catalog, Spark 3.5+, Python 3.10+).",
            "Use pyspark.sql.functions as F; keep business logic identical; no hard-coded credentials.",
            f"User request: {state['request']}",
        ]
        if prior:
            lines.append("Earlier requests in this conversation: " + " | ".join(prior))
        return {"instructions": "\n".join(lines)}

    def submit_darts(state: AgentState) -> dict:
        existing = state.get("session_run_id") or ""
        if existing == "0":  # left by an older version; not a real run
            existing = ""
        follow_up = bool(existing)
        send_file = bool(state.get("source_attached")) or not follow_up or s.followup_send_file
        content = (state.get("source_code") or "") if send_file else ""
        run = get_client().submit(state["instructions"], state.get("source_file_name") or "input.sql", content,
                                  run_id=existing or "0")
        run_id = str(run.get("run_id") or existing)  # what DARTS is working on: poll this one
        session_run_id = existing or run_id  # the chat's run id stays the first one, always
        if follow_up and run_id != existing:
            log.warning(f"DARTS returned run_id {run_id} for a follow-up on session run {existing}; "
                        f"polling {run_id}, keeping {existing} as the session run id", extra={"run_id": run_id})
        submitted_at = run.get("submitted_at") or now_iso()
        status = _darts_state(run) or "ACCEPTED"
        audit.log_event(**audit_ids(state), run_id=session_run_id, instruction=state["instructions"], status=status,
                        event_type="SUBMITTED", submitted_at=submitted_at, status_response=run)
        audit.upsert_session(**audit_ids(state), run_id=session_run_id, status=status, submitted_at=submitted_at,
                             status_response=run)
        return {"run_id": run_id, "session_run_id": session_run_id, "run_kind": "follow_up" if follow_up else "new",
                "run_status": run, "submitted_at": submitted_at}

    def poll_darts(state: AgentState) -> dict:
        run_id = state["run_id"]
        status = get_client().wait(run_id, timeout_s=s.tool_wait_s, raise_on_timeout=False, raise_on_failure=False)
        st = _darts_state(status)
        out: dict = {"run_status": status,
                     "submitted_at": state.get("submitted_at") or status.get("submitted_at") or ""}
        if st in TERMINAL_OK:
            out["completed_at"] = status.get("completed_at") or now_iso()
            out["download_file"] = download_available(status, s.download_file_field)
        elif st in TERMINAL_FAIL:
            out["completed_at"] = status.get("failed_at") or status.get("completed_at") or now_iso()
            out["error"] = f"DARTS run {run_id} {st}: {status.get('message') or 'no details'}"
        else:
            out["pending"] = True
        return out

    def session_run(state: AgentState) -> str:
        return state.get("session_run_id") or state.get("run_id") or ""

    def turn_folder(state: AgentState) -> str | None:
        # all queries of a chat go under the session run id: <volume>/<session_run_id>/<request_id>/
        if store is None or not session_run(state):
            return None
        return store.path(session_run(state), state.get("request_id") or "turn")

    def do_postprocess(state: AgentState) -> dict:
        run_id = state["run_id"]
        zip_bytes = get_client().get_result(run_id)
        folder = turn_folder(state)
        result = postprocess(zip_bytes, store, folder)
        artifacts = dict(result.artifacts)
        if folder and state.get("download_base_url"):
            artifacts["download_url"] = (f"{state['download_base_url'].rstrip('/')}/download/{session_run(state)}/"
                                         f"{state.get('request_id') or 'turn'}")
        return {"files": [f.__dict__ for f in result.files], "artifacts": artifacts}

    def respond(state: AgentState) -> dict:
        intent = state.get("intent") or {}
        run_id = session_run(state) or None  # the chat's run id
        darts_run_id = state.get("run_id") or None  # the run DARTS actually worked on for this query
        files = state.get("files", [])
        artifacts = dict(state.get("artifacts") or {})
        st = state.get("run_status") or {}
        darts_state = _darts_state(st)
        if state.get("error"):
            status = "failed"
            answer = f"Conversion failed: {state['error']}"
        elif state.get("pending"):
            status = "processing"
            answer = (f"DARTS run {run_id} is still {st.get('status', 'running')} ({st.get('progress_percentage', '?')}%). "
                      f"Call convert_code again with resume_run_id=\"{darts_run_id}\" and the same chat_session_id "
                      "to get the result.")
        elif run_id:
            status = "completed"
            langs = f" ({intent['source_language']} -> {intent['target_language']})" if intent.get("source_language") else ""
            parts = [f"DARTS run {run_id} completed{langs}."]
            if st.get("message"):
                parts.append(f"DARTS: {st['message']}")
            if not state.get("download_file"):
                parts.append("DARTS reported no result file for this request (DownloadFile = false).")
            for f in files:
                flag = "syntax OK" if f["syntax_ok"] else f"SYNTAX ERROR {f['syntax_error']}"
                parts.append(f"\n### {f['path']} ({flag})\n```{f['language']}\n{f['content']}\n```")
            if artifacts.get("download_url"):
                parts.append(f"\n**[Download the converted code (zip)]({artifacts['download_url']})**")
            if artifacts.get("zip_file"):
                parts.append(f"\nZip stored in Unity Catalog Volume: `{artifacts['zip_file']}`")
            answer = "\n".join(parts)
        else:
            status = "declined"
            answer = ("This agent only handles code conversion requests (for example SQL to PySpark) and changes to "
                      "code it converted earlier in this chat. Please ask Genie Code directly for other tasks.")

        # Volume paths for this turn's records (written below, best effort)
        folder = turn_folder(state) if status != "declined" else None
        if folder:
            artifacts.setdefault("metadata_file", store.path(run_id, METADATA_NAME))
            artifacts["status_response_file"] = posixpath.join(folder, STATUS_RESPONSE_NAME)
            artifacts["final_response_file"] = posixpath.join(folder, FINAL_RESPONSE_NAME)

        primary = next((f for f in files if f["language"] == "python"), files[0] if files else None)
        response = {
            "status": status,
            "message": answer,
            "chat_session_id": state.get("genie_session_id"),
            "genie_session_id": state.get("genie_session_id"),
            "session_id_source": state.get("session_id_source"),
            "request_id": state.get("request_id"),
            "run_id": run_id,  # session run id: the same for every query in this chat
            "darts_run_id": darts_run_id,  # differs from run_id only if DARTS returned a new id for this query
            "run_kind": state.get("run_kind") or None,
            "operation": s.operation_type or "CODE_TRANSFORM",
            "intent": intent or None,
            "darts_status": {k: st.get(k) for k in ("status", "progress_percentage", "message")} if st else None,
            "status_response": st or None,  # full get_status response
            "download_file": bool(state.get("download_file")) if status == "completed" else None,
            "submitted_at": state.get("submitted_at") or None,
            "completed_at": state.get("completed_at") or None,
            "artifacts": artifacts,
            "generated_files": [
                {k: f.get(k) for k in ("file_name", "path", "file_type", "language", "size_bytes", "volume_path",
                                        "syntax_ok", "syntax_error", "content")}
                for f in files
            ],
            "primary_file": {k: primary[k] for k in ("file_name", "file_type", "content")} if primary else None,
            "error": state.get("error") or None,
        }

        if folder:
            try:
                store.write_json(artifacts["metadata_file"], {
                    "run_id": run_id, "chat_session_id": state.get("genie_session_id"),
                    "genie_session_id": state.get("genie_session_id"),
                    "session_id_source": state.get("session_id_source"), "caller": state.get("caller"),
                    "latest_request_id": state.get("request_id"), "status": darts_state or status,
                    "submitted_at": state.get("submitted_at"), "completed_at": state.get("completed_at"),
                    "updated_at": now_iso(),
                })
                store.write_json(artifacts["status_response_file"], st)
                store.write_json(artifacts["final_response_file"], response)
            except Exception:  # noqa: BLE001
                log.exception("could not write run records to the Volume", extra={"run_id": run_id})

        db_status = {"failed": darts_state if darts_state in TERMINAL_FAIL else "FAILED",
                     "declined": "DECLINED"}.get(status) or darts_state or status.upper()
        audit.log_event(**audit_ids(state), run_id=run_id, instruction=state.get("instructions") or state.get("request"),
                        status=db_status, event_type=status.upper(), submitted_at=state.get("submitted_at"),
                        completed_at=state.get("completed_at"), result=response, error_message=state.get("error"),
                        status_response=st or None)
        audit.upsert_session(**audit_ids(state), run_id=run_id, status=db_status,
                             submitted_at=state.get("submitted_at"), completed_at=state.get("completed_at"),
                             status_response=st or None)

        turn = {"request": state.get("request"), "source_code": state.get("source_code"),
                "source_file_name": state.get("source_file_name"), "run_id": run_id, "session_run_id": run_id}
        return {"answer": answer, "response": response, "history": [turn]}

    # ---------------- graph ----------------
    g = StateGraph(AgentState)
    g.add_node("start", start)
    g.add_node("lookup_session", _timed("lookup_session", lookup_session))
    g.add_node("load_source", _timed("load_source", load_source))
    g.add_node("classify_intent", _timed("classify_intent", detect_intent))
    g.add_node("build_instructions", _timed("build_instructions", build_instructions))
    g.add_node("submit_darts", _timed("submit_darts", submit_darts))
    g.add_node("poll_darts", _timed("poll_darts", poll_darts))
    g.add_node("postprocess", _timed("postprocess", do_postprocess))
    g.add_node("respond", respond)

    g.add_edge(START, "start")
    g.add_edge("start", "lookup_session")
    g.add_conditional_edges(
        "lookup_session",
        lambda st: "respond" if st.get("error") else ("poll_darts" if st.get("resume_run_id") else "load_source"),
    )
    g.add_conditional_edges("load_source", lambda st: _route(st, "classify_intent"))
    g.add_conditional_edges(
        "classify_intent",
        lambda st: "respond" if st.get("error") or st["intent"]["intent"] not in SUPPORTED_INTENTS else "build_instructions",
    )
    g.add_conditional_edges("build_instructions", lambda st: _route(st, "submit_darts"))
    g.add_conditional_edges("submit_darts", lambda st: _route(st, "poll_darts"))
    g.add_conditional_edges(
        "poll_darts",
        lambda st: "respond" if st.get("error") or st.get("pending") or not st.get("download_file") else "postprocess",
    )
    g.add_edge("postprocess", "respond")
    g.add_edge("respond", END)
    # POC: in-memory checkpoints (lost on app restart); the Delta session table survives restarts.
    return g.compile(checkpointer=checkpointer if checkpointer is not None else InMemorySaver())


def run_conversion(graph, inputs: dict, thread_id: str | None = None) -> dict:
    """Run one turn. thread_id is the chat session id (chat_session_id = Genie Code thread id).
    Without one, a new id is generated (follow-ups then can't find the run). Returns the structured response."""
    source = inputs.get("session_id_source") or ("caller" if thread_id else "generated")
    thread_id = str(thread_id) if thread_id else str(uuid.uuid4())
    state_in = {"source_code": "", "source_path": "", "resume_run_id": "", **inputs, "session_id_source": source,
                "genie_session_id": thread_id, "request_id": inputs.get("request_id") or str(uuid.uuid4())}
    out = graph.invoke(state_in, config={"configurable": {"thread_id": thread_id}})
    return out["response"]
