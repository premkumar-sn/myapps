# DARTS Code-to-Code agent for Genie Code (POC)

A custom AI agent that lets a Databricks **Genie Code** user convert code by chatting ("Convert this SQL to
PySpark"), with the conversion done by the **DARTS** Code-to-Code API. The agent runs as a **Databricks App** and is
exposed to Genie Code as an **MCP server** with a single tool, `convert_code`.

```
Genie Code (Agent mode)
   │  MCP tool: convert_code(request, chat_session_id = Genie Code thread id, source_code, ...)
   ▼
Databricks App "mcp-darts-convert"  (LangGraph agent)
   lookup session run_id → load source → detect intent (LLM) → build instructions
   → DARTS: POST /runs → poll GET /runs/{run_id} → GET /runs/{run_id}/result (if DownloadFile)
   → store zip + files in a UC Volume → audit rows in Delta → one curated answer + zip download link
   ▼
DARTS REST API  (today: mock at https://mockapi-3gez.onrender.com/api/v1, set by DARTS_BASE_URL)
```

## Features

- **One tool, whole flow.** `convert_code` submits, waits (up to `DARTS_TOOL_WAIT_S`), downloads and answers. If
  DARTS is slower, it answers `processing` and Genie Code calls again with `resume_run_id`.
- **One DARTS run per Genie Code thread.** The first query creates the run (no `run_id` sent; DARTS assigns one).
  That `run_id` is stored in `workspace.darts.conversion_audit_log` and sent with every follow-up in the thread
  ("now use window functions").
- **Intent routing.** An LLM (with keyword fallback) decides between a new conversion, a change to the earlier
  result, or not a conversion (declined, so Genie Code answers itself).
- **Artifacts in Unity Catalog.** Zip, extracted files, DARTS status and the final answer are stored per query in
  `/Volumes/workspace/default/darts_artifacts/<run_id>/<request_id>/`. The chat gets a download link; nothing is
  written to workspace folders.
- **Audit trail.** A session table (one row per thread) and an event table (one row per submit/complete/fail)
  written through a SQL warehouse.
- **Configurable backend.** Point `DARTS_BASE_URL` at the real API, or switch to a DARTS MCP server or a Unity
  Catalog HTTP connection, with settings only.

## Documentation

| Document | Contents |
|---|---|
| [DEPLOYMENT.md](DEPLOYMENT.md) | **Start here to deploy.** Step-by-step web-UI deployment, Genie Code setup, checks, every `app.yaml` setting, permissions, monitoring, data cleanup, switching to real DARTS, troubleshooting |
| [PROJECT_DOCUMENTATION.md](PROJECT_DOCUMENTATION.md) | How it works: architecture, request flow, modules, tool response format, DARTS contract, tests, known issues |

## Repository layout

| Path | What |
|---|---|
| `app.yaml` | Databricks App definition and settings |
| `requirements.txt` | Runtime dependencies (installed by Databricks Apps) |
| `darts_agent/mcp_server.py` | Entry point: MCP server, the `convert_code` tool, zip download route |
| `darts_agent/graph.py` | LangGraph workflow: session lookup, submit, poll, post-process, answer |
| `darts_agent/darts_client.py` | DARTS REST client (direct / UC proxy / fake transports, retries, polling) |
| `darts_agent/darts_mcp_client.py` | Same interface over MCP (`DARTS_TRANSPORT=mcp`) |
| `darts_agent/intent.py` | Intent and language detection (LLM with keyword fallback) |
| `darts_agent/postprocess.py` | Volume storage, zip extraction, Python syntax check |
| `darts_agent/audit.py` | Session and event tables via a SQL warehouse |
| `darts_agent/config.py` | Settings from environment variables, JSON logging |
| `darts_agent/responses_agent.py` | MLflow `ResponsesAgent` wrapper (notebooks, AI Playground) |
| `darts_agent/fake_darts.py` | In-process fake of the DARTS API (tests, `DARTS_TRANSPORT=fake`) |
| `darts_mcp_mock/` | Optional app exposing the DARTS mock REST API as MCP tools |
| `sql/02_create_audit_tables.sql` | Volume, audit tables and grants (**required**) |
| `sql/01_create_darts_connection.sql` | Unity Catalog HTTP connection (optional, `proxy` transport) |
| `notebooks/` | Run the agent in a notebook; check the UC proxy |
| `tests/` | pytest suite, fully offline |

## Quick start

**Deploy to Databricks** (web UI only): follow [DEPLOYMENT.md](DEPLOYMENT.md). In short:
1. Create a Git folder from the `myapps` repo in the workspace; the app's folder is `myapps/mcp-darts-convert`.
2. Create the app `mcp-darts-convert` with the LLM endpoint and a SQL warehouse as resources.
3. Run `sql/02_create_audit_tables.sql` with the app's service principal ID.
4. Set `DATABRICKS_WAREHOUSE_ID` in `app.yaml` and **Deploy**.
5. In Genie Code, add the app as an MCP server, add the custom instruction, and use Agent mode.

**Run locally** (PowerShell, Python 3.10+):

```powershell
python -m venv .venv
```

```powershell
.\.venv\Scripts\Activate.ps1
```

```powershell
pip install -r requirements.txt pytest
```

```powershell
python -m pytest -q
```

```powershell
$env:DARTS_TRANSPORT = "fake"; $env:DARTS_VOLUME_PATH = ""; python -m darts_agent.mcp_server
```

The server listens on `http://localhost:8000/mcp`; try it with `npx @modelcontextprotocol/inspector`.

## Status

Proof of concept.
- **The backend is a mock:** it returns the same canned PySpark whatever code it gets, and requires the file on
  every POST, so follow-ups re-send the code (`DARTS_FOLLOWUP_SEND_FILE=true`).
- **Not production-ready yet:** the app calls DARTS as its own service principal, and conversation memory is
  in-process.
- **Tests:** the pytest suite hasn't been run in full yet.

Known issues and next steps are in [PROJECT_DOCUMENTATION.md](PROJECT_DOCUMENTATION.md#14-known-issues-and-limitations).
