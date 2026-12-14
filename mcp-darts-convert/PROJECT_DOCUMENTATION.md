# DARTS Code-to-Code Agent: Project Documentation

| | |
|---|---|
| **Package** | `darts-convert-agent` 0.1.0 (proof of concept) |
| **Purpose** | Let a Databricks Genie Code user convert existing code (mainly SQL to PySpark) by chatting; DARTS does the conversion |
| **Stack** | Python 3.10+, LangGraph, MCP (FastMCP), MLflow ResponsesAgent, Databricks SDK, httpx, uvicorn |
| **Runs on** | Databricks Apps; also runs locally and in notebooks |
| **Backend today** | DARTS mock REST API, `https://mockapi-3gez.onrender.com/api/v1` |

Written from the source code on 2026-12-01; updated 2026-12-03 for the single tool, Task 2 post-processing and audit
tables, 2026-12-07 for the session flow (run_id per chat session, follow-ups, DownloadFile), 2026-12-09 for the
fixed session run id, and 2026-12-14 for the repository cleanup. [README.md](README.md) is the short overview;
[DEPLOYMENT.md](DEPLOYMENT.md) has the deployment steps, settings, permissions and operations. This file explains
how the code works.

## Contents

1. [Overview](#1-overview)
2. [Architecture](#2-architecture)
3. [Repository layout](#3-repository-layout)
4. [How a request flows](#4-how-a-request-flows)
5. [Modules](#5-modules)
6. [MCP tool reference](#6-mcp-tool-reference)
7. [DARTS API contract](#7-darts-api-contract)
8. [Configuration](#8-configuration)
9. [Local development](#9-local-development)
10. [Deployment](#10-deployment)
11. [Testing](#11-testing)
12. [Error handling and logging](#12-error-handling-and-logging)
13. [Security](#13-security)
14. [Known issues and limitations](#14-known-issues-and-limitations)
15. [Extending the project](#15-extending-the-project)
16. [Troubleshooting](#16-troubleshooting)
17. [Glossary](#17-glossary)

---

## 1. Overview

A user in Genie Code (Agent mode) types something like *"Convert this SQL to PySpark: SELECT ..."*. Genie Code calls
this project's agent over MCP. The agent:

1. looks up the chat session's DARTS `run_id` in a Delta table (none means a new run);
2. loads the source code (pasted, or from a workspace or volume path); follow-ups need none;
3. checks that the request is a code conversion, or a change to code converted earlier in the chat, and declines
   anything else;
4. sends the instructions to DARTS with the `run_id` (`0` for a new run, with the file), then polls until the run
   is `COMPLETED` or `FAILED` (or answers "processing" with a `run_id` that a second call resumes);
5. if DARTS says a file is available (`DownloadFile`), downloads the result zip, stores it in a Unity Catalog
   Volume (Task 2), extracts it and syntax-checks any Python;
6. returns one curated response: the DARTS status response, the converted code, and a link to download the zip;
7. records the submission and the get_status response in two Delta audit tables.

Nothing is written to workspace folders.

**In scope:** the DARTS *Code to Code* capability.
**Not implemented:** spec-to-code, code-to-spec, code-to-test and chat-to-code (named only in a comment in `intent.py`).

> The hosted mock returns **the same canned PySpark whatever code you send**. It proves the
> plumbing, not the conversion quality.

## 2. Architecture

```mermaid
flowchart TD
    U[User in Genie Code] -->|"MCP: convert_code"| A["App 1: mcp-darts-convert<br/>darts_agent.mcp_server"]
    A --> G["LangGraph agent<br/>graph.py"]
    G -->|intent| L["Databricks chat model<br/>or keyword rules"]
    G -->|"transport = mcp"| M["App 2: mcp-darts-mock<br/>darts_mcp_mock.server"]
    G -->|"transport = direct"| R["DARTS mock REST API"]
    G -->|"transport = proxy"| P["Unity Catalog HTTP connection"]
    G -->|"transport = fake"| F["In-process FakeDarts"]
    M -->|REST| R
    P -->|REST| R
    G -->|"zip, extracted files, metadata"| V["UC Volume<br/>workspace.default.darts_artifacts"]
    T["workspace.darts audit tables"]
    G <-->|"run_id lookup + audit rows (SQL warehouse)"| T
    U -.->|"download link: GET /download/run_id/request_id"| A
    A -.-> V
```

### Two routing layers

| Layer | Decided by | Based on |
|---|---|---|
| 1 | Genie Code | The docstring of the `convert_code` tool |
| 2 | The agent (`classify_intent`) | An LLM, or keyword rules when there is no LLM |

### Transports

`DARTS_TRANSPORT` selects how the agent reaches DARTS. Every option exposes the same `DartsClient` interface, so the
graph does not change.

| Value | Path | Use it for |
|---|---|---|
| `mcp` | Agent → DARTS MCP server → DARTS | The target design; the default in `config.py` |
| `direct` | Agent → REST API | Simplest networked setup; **the value set in `app.yaml`** |
| `proxy` | Agent → Unity Catalog connection → REST API | Keeping DARTS credentials in Unity Catalog |
| `fake` | In-process stand-in | Offline demos and tests |

Any unrecognised value falls through to `proxy`.

## 3. Repository layout

```text
darts-convert-agent/
├── app.yaml                     App 1 (agent) definition for Databricks Apps
├── pyproject.toml               Project metadata, dependencies, pytest settings
├── requirements.txt             Runtime dependencies (installed by Databricks Apps)
├── .gitignore
├── README.md                    Overview and quick start
├── DEPLOYMENT.md                Deployment steps, settings, permissions, operations
├── PROJECT_DOCUMENTATION.md     This file
├── darts_agent/                 The agent
│   ├── config.py                Settings (environment variables), JSON logging
│   ├── darts_client.py          REST client, transports, retry, polling
│   ├── darts_mcp_client.py      Same interface, over MCP
│   ├── fake_darts.py            In-process fake of the DARTS API
│   ├── intent.py                Intent and language detection
│   ├── graph.py                 LangGraph workflow, conversation memory
│   ├── postprocess.py           Task 2: Volume storage, extraction, syntax check
│   ├── audit.py                 Audit tables via a SQL warehouse
│   ├── mcp_server.py            MCP tool for Genie Code, zip download route (entry point)
│   └── responses_agent.py       MLflow ResponsesAgent wrapper
├── darts_mcp_mock/              Stand-in for the real DARTS MCP server
│   ├── app.yaml                 App 2 definition
│   └── server.py                Wraps the REST API as MCP tools
├── notebooks/
│   ├── 01_spike_uc_proxy.py     Checks multipart and zip through the UC proxy
│   └── 02_test_agent_in_notebook.py
├── sql/
│   ├── 01_create_darts_connection.sql
│   └── 02_create_audit_tables.sql   Volume, audit tables, grants
└── tests/
    ├── test_agent.py            Client, intent, graph, MCP surface, CORS
    └── test_mcp_path.py         Agent to DARTS over MCP
```

## 4. How a request flows

```mermaid
stateDiagram-v2
    [*] --> start
    start --> lookup_session
    lookup_session --> poll_darts: resume_run_id given
    lookup_session --> load_source: new query
    load_source --> classify_intent
    load_source --> respond: error
    classify_intent --> build_instructions: conversion or modification
    classify_intent --> respond: unsupported or error
    build_instructions --> submit_darts
    build_instructions --> respond: error
    submit_darts --> poll_darts
    submit_darts --> respond: error
    poll_darts --> postprocess: COMPLETED, DownloadFile true
    poll_darts --> respond: DownloadFile false, FAILED, still running, or error
    postprocess --> respond
    respond --> [*]
```

| Node | What it does |
|---|---|
| `start` | Clears the previous turn's outputs; with `resume_run_id`, jumps to `poll_darts` |
| `lookup_session` | Reads the session run id (the chat's first `run_id`) from `conversion_audit_log`; falls back to in-memory state |
| `load_source` | Uses `source_code`, then `source_path` (`/Volumes/...` or workspace). A follow-up needs no source. Fails if there is no source and no earlier run |
| `classify_intent` | Returns intent (`code_conversion`, `code_modification`, `unsupported`), capability, languages |
| `build_instructions` | New run: "Convert the attached ...". Follow-up: "Apply the following change ...". Plus platform rules, the request and up to 3 earlier requests |
| `submit_darts` | `POST /runs` with `run_id` (`0` or the session's) and the file only when needed; writes a `SUBMITTED` event and the session row |
| `poll_darts` | Polls until `COMPLETED` or `FAILED`, for up to `DARTS_TOOL_WAIT_S`; reads `DownloadFile` |
| `postprocess` | Only when `DownloadFile` is true: downloads the zip, stores it and the extracted files in the turn's Volume folder, syntax-checks Python |
| `respond` | Builds the curated response; writes `session_metadata.json`, `status_response.json` and `final_response.json`; writes the final event and session row; appends to history |

### Result status

| `status` | Meaning |
|---|---|
| `completed` | DARTS reported `COMPLETED`; files are included when `DownloadFile` was true |
| `processing` | DARTS is still running; call `convert_code` again with `resume_run_id` |
| `declined` | Not a code conversion request; DARTS was not called |
| `failed` | DARTS reported `FAILED` (its status response is included), or a step failed; see `error` and `message` |

### Task 2 artifacts in the Volume

```text
<DARTS_VOLUME_PATH>/<run_id>/
├── session_metadata.json          run_id, chat_session_id, caller, latest request_id, status, timestamps
└── <request_id>/                  one folder per tool call (turn) on this run
    ├── status_response.json       the get_status response
    ├── response.zip               the zip DARTS returned (only when DownloadFile is true)
    ├── extracted/...              the zip, extracted (unsafe paths skipped)
    └── final_response.json        the curated response sent to Genie Code
```

### Audit tables

| Table | Grain | Written |
|---|---|---|
| `workspace.darts.conversion_audit_log` | One row per `genie_session_id` (MERGE). **Also the run_id lookup**; its `run_id` is set by the first query and never overwritten | Immediately on submit and on every final answer: `run_id`, `status`, `last_submitted_at`, `last_completed_at`, `status_response` |
| `workspace.darts.conversion_audit_log_history` | One row per event | `SUBMITTED`, then `COMPLETED`, `FAILED`, `PROCESSING` or `DECLINED`, with `instruction`, `status_response` (DARTS response JSON), `result` (curated response JSON) and `error_message` |

`genie_session_id` is the tool's `chat_session_id`, which is **Genie Code's thread id** (Genie Code knows it and
passes it, as the tool description asks); `caller` comes from the `X-Forwarded-Email` header that
Databricks Apps adds; `request_id` identifies one tool call; `event_id` is a random id per history row. Statements go
through a SQL warehouse. History rows are written on a background thread; the session row and the lookup run
immediately. A failed statement is logged and never fails a conversion. Without `DATABRICKS_WAREHOUSE_ID` they are
skipped (and the lookup uses in-memory state only).

### Session flow (one DARTS run per chat session)

| Step | First request in a chat (user attaches code) | Follow-up in the same chat (no file) |
|---|---|---|
| 1 | Genie Code calls `convert_code` with `chat_session_id`, the request and the code | Same `chat_session_id`, the request only |
| 2 | Agent looks up the session in `conversion_audit_log`: **no record** | Finds the session's `run_id` |
| 3 | `POST /runs` with instructions and the file, no `run_id` field (DARTS assigns one; `DARTS_NEW_RUN_ID` sends a value instead) | `POST /runs` with that `run_id` and instructions, **no file** (see `DARTS_FOLLOWUP_SEND_FILE`) |
| 4 | Poll `get_status` until `COMPLETED` or `FAILED` | Same |
| 5 | `COMPLETED` + `DownloadFile` true: call `get_result`. `DownloadFile` false, or `FAILED`: don't | Same |
| 6 | Store the get_status response in both tables; return one curated response (get_status + get_result) | Same |

- The lookup reads the Delta table first and falls back to the app's in-memory conversation state if the warehouse
  is unavailable. The session row is written immediately (not in the background), so the next turn finds it.
- **One run id per chat:** the `run_id` DARTS returns for the first query is the session run id. Every later query
  in the chat sends it, it never changes in the session table, and all queries' Volume folders sit under it. If
  DARTS answers a follow-up with a different `run_id` (today's mock does, because it ignores `run_id`), the agent
  polls and downloads that one for the current query (`darts_run_id`) but still sends the first one next time.
- A follow-up with newly attached code sends that run's `run_id` **and** the new file.
- Requests are recognised as follow-ups by the `code_modification` intent ("now use window functions", "rename
  the columns"), which is only possible when the session already has a run.

A syntax error in the generated Python does **not** make the run `failed`; check `syntax_ok` on each file.

### Conversation memory

State is checkpointed by `thread_id`, which is the `chat_session_id`. It keeps earlier requests (added to the DARTS
instructions), the last source (re-sent on follow-ups when `DARTS_FOLLOWUP_SEND_FILE=true`) and a fallback copy of
the run_id. Storage is LangGraph's `InMemorySaver`, so it is lost on restart; the Delta session table is what
survives restarts.

## 5. Modules

### `config.py`
- `Settings`: frozen dataclass; each field reads its environment variable when an instance is created.
- `JsonFormatter`, `get_logger`: one JSON object per line on stdout.

### `darts_client.py`
- `DartsClient`: `submit` (with `run_id`; file optional for a follow-up), `get_status`, `wait` (can return a
  FAILED or still-running status instead of raising), `get_result`, and `convert` (all of them in sequence).
- `download_available`: reads the `DownloadFile` flag in any casing (missing means true).
- `DartsClient.from_settings`: creates the client for the configured transport.
- `DirectTransport`: plain HTTP, with a bearer token if `DARTS_API_KEY` is set.
- `UCProxyTransport`: calls `/api/2.0/unity-catalog/connections/<name>/proxy` using the caller's Databricks identity.
- `DartsError`: carries `status_code` and `run_id`.

Run states treated as success: `COMPLETED`, `SUCCEEDED`. As failure: `FAILED`, `CANCELLED`, `CANCELED`, `ERROR`.
Anything else means "keep polling".

### `darts_mcp_client.py`
- `DartsMcpClient`: a `DartsClient` subclass that calls MCP tools; opens a new MCP session for every call.
- With `DARTS_MCP_AUTH=databricks`, adds a Databricks OAuth header to each call.
- `_run`: runs async code from sync code, using a thread when a loop is already running (for example, in notebooks).
- Decodes `zip_b64`, or rebuilds a zip from `files` if a server returns only text.

### `intent.py`
- `classify_intent`: asks the model at `LLM_ENDPOINT`; uses the rules if it is unset or the call fails.
- `rule_based_intent`: looks for verbs such as *convert, translate, migrate, port, rewrite, transform*, or the
  pattern *"X to pyspark"*; when the session already has a run, change verbs (*use, add, rename, change, fix...*)
  mean `code_modification`.
- `_message_text`: reads the model reply when it comes as a list of content blocks (gpt-oss reasoning + text).
- `CAPABILITY_BY_INTENT`: maps an intent to a DARTS capability.

### `graph.py`
- `build_graph(...)`: builds the workflow. Client, settings, workspace client, intent function and checkpointer can
  all be injected for tests.
- `run_conversion(graph, inputs, thread_id)`: runs one turn and returns the result dictionary.
- `_timed`: wraps nodes (except `respond`) with logging and error capture.

### `postprocess.py`
- `VolumeStore`: reads and writes Volume files; local filesystem when the Volume is mounted (notebooks, tests),
  Databricks Files API otherwise (Apps).
- `unzip_result`: reads files in memory, skips directories, `..`, absolute and drive-letter paths, syntax-checks
  `.py` files with `compile()` (the code is never executed).
- `postprocess`: validates the zip, then stores it and the extracted files in the turn's folder.

### `audit.py`
- `AuditLogger.lookup_run_id` (SELECT from the session table), `log_event` (INSERT into history, background) and
  `upsert_session` (MERGE into the session table, immediate), with named parameters; table names are validated.
- `to_timestamp`: normalises DARTS timestamps (7 fractional digits, `Z`) to UTC microseconds.
- `sql_warehouse_executor`: Statement Execution API through the Databricks SDK.

### `mcp_server.py`
- The App 1 entry point: MCP over streamable HTTP at `/mcp`, stateless, with CORS.
- One tool, `convert_code`; reads the caller and the App's base URL from the request.
- `GET /download/{run_id}/{request_id}`: streams that turn's `response.zip` from the Volume as an attachment.
- Runs the synchronous graph in a worker thread.

### `responses_agent.py`
- `DartsConversionAgent`: MLflow `ResponsesAgent` for AI Playground, evaluation and optional Model Serving.
- Uses the latest user message as the request. `custom_inputs`: `source_code`, `source_path`, `source_language`,
  `target_language`, `chat_session_id` (or `conversation_id`), `resume_run_id` (or `run_id`), `caller`.
  `custom_outputs`: the structured response.

### `darts_mcp_mock/server.py`
- The App 2 entry point. Wraps `DartsClient` as three MCP tools. Delete it once DARTS ships a real MCP server.

### `fake_darts.py`
- `FakeDarts`: `httpx.MockTransport` handler that reproduces the mock API (503 cold starts, failed runs) plus the
  session contract: `run_id` on POST, follow-ups without a file, `DownloadFile`. `strict_file=True` behaves like
  today's mock (file required on every POST).

### Notebooks and SQL
- `01_spike_uc_proxy.py`: GET, multipart POST and zip download through the Unity Catalog proxy.
- `02_test_agent_in_notebook.py`: conversion, follow-up and declined request. It uses `proxy` transport and a different
  LLM endpoint from `app.yaml`; change both as needed.
- `01_create_darts_connection.sql`: creates `darts_conn`, grants access, and runs a smoke test. The `POST` test is
  **expected to fail with 415**, because SQL `http_request` sends JSON and the mock accepts only multipart.

## 6. MCP tool reference

### App 1: agent

#### `convert_code` (the only tool)

| Argument | Default | Description |
|---|---|---|
| `request` | required | The user's request in their own words |
| `chat_session_id` | **required** | **Genie Code's thread id** (e.g. `174478305916692`), the same on every call in the thread. String or number. If it is empty or unusable, a new id is generated (`session_id_source: generated`) and follow-ups cannot find the run |
| `source_code` | `""` | Code to convert; omit for follow-up changes |
| `source_path` | `""` | `/Workspace/...` or `/Volumes/...` path; used if `source_code` is empty |
| `source_language` | `""` | For example `sql`, `tsql` |
| `target_language` | `""` | Detected from the request; defaults to `pyspark` |
| `resume_run_id` | `""` | Only to resume a run that returned `processing` |

Example response:

```json
{
  "status": "completed",
  "message": "DARTS run <run_id> completed (sql -> pyspark). ... [Download the converted code (zip)](https://<app-url>/download/<run_id>/<request_id>)",
  "chat_session_id": "174478305916692",
  "genie_session_id": "174478305916692",
  "session_id_source": "genie_thread_id",
  "request_id": "<uuid>",
  "run_id": "<uuid>",
  "darts_run_id": "<uuid>",
  "run_kind": "new",
  "operation": "CODE_TRANSFORM",
  "intent": {"intent": "code_conversion", "capability": "code_to_code", "source_language": "sql", "target_language": "pyspark", "reason": "rule match"},
  "darts_status": {"status": "COMPLETED", "progress_percentage": 100, "message": "Transformation completed successfully"},
  "status_response": {"run_id": "<uuid>", "status": "COMPLETED", "DownloadFile": true, "...": "full get_status response"},
  "download_file": true,
  "submitted_at": "2026-11-30T10:00:11.6636615Z",
  "completed_at": "2026-11-30T10:03:50.4763789Z",
  "artifacts": {
    "zip_file": "/Volumes/workspace/default/darts_artifacts/<run_id>/<request_id>/response.zip",
    "extraction_directory": "/Volumes/workspace/default/darts_artifacts/<run_id>/<request_id>/extracted",
    "download_url": "https://<app-url>/download/<run_id>/<request_id>",
    "metadata_file": "/Volumes/workspace/default/darts_artifacts/<run_id>/session_metadata.json",
    "status_response_file": "/Volumes/workspace/default/darts_artifacts/<run_id>/<request_id>/status_response.json",
    "final_response_file": "/Volumes/workspace/default/darts_artifacts/<run_id>/<request_id>/final_response.json"
  },
  "generated_files": [
    {"file_name": "transformed_script.py", "path": "transformed_script.py", "file_type": ".py", "language": "python",
     "size_bytes": 237, "volume_path": ".../extracted/transformed_script.py", "syntax_ok": true, "syntax_error": null,
     "content": "..."}
  ],
  "primary_file": {"file_name": "transformed_script.py", "file_type": ".py", "content": "..."},
  "error": null
}
```

The shape follows `final_response` in `darts_integration_poc.ipynb` (`run_id`, `operation`, `artifacts`,
`generated_files`, `primary_file`), extended with session, audit and download fields.

#### `GET /download/{run_id}/{request_id}`

`run_id` is the **session run id**: the first `run_id` DARTS returned in this chat, the same on every response
of the chat. `darts_run_id` is the run DARTS actually worked on for this query; it differs only if DARTS returned a
new id (today's mock does). `run_kind` is `new`, `follow_up` or `resume`. With `DownloadFile` false, `generated_files` is empty and there is no
zip or download link.

Not an MCP tool: an HTTP route on App 1 that returns one turn's `response.zip` from the Volume. The link in the answer
points here. 400 for an invalid id, 404 if there is no zip or no Volume configured.

### App 2: DARTS MCP mock

| Tool | Arguments | Returns |
|---|---|---|
| `darts_code_to_code_submit` | `instructions`, `file_name`, `file_content` (optional for a follow-up), `operation_type`, `run_id` | Run details with `run_id` |
| `darts_get_run_status` | `run_id` | Status and progress |
| `darts_get_run_result` | `run_id` | `files[]` and `zip_b64` |

DARTS errors are returned as `{error, status_code, run_id}`.

## 7. DARTS API contract

Recorded from probing the mock on 2026-11-30 and 2026-12-09.

| Call | Behaviour |
|---|---|
| `POST /runs` | `multipart/form-data` with `instructions`, a non-empty `file` and (sent by this project, as in the notebook) `operation-type=CODE_TRANSFORM`. Optional `run_id`: the mock uses any value it receives as the run's id (`0` included) and generates a UUID only when the field is absent. Returns 202 with `run_id`, `submitted_at`, `download_file`. JSON returns 415 |
| `GET /runs/{run_id}` | `ACCEPTED` → `PROCESSING` → `COMPLETED`, about 12 s. Unknown id returns 404 |
| `GET /runs/{run_id}/result` | Zip containing `transformed_script.py` |

The mock has no authentication. It sleeps when idle and returns 503 for about 30 to 60 s while waking.

## 8. Configuration

| Variable | Code default | `app.yaml` | Purpose |
|---|---|---|---|
| `DARTS_TRANSPORT` | `mcp` | `direct` | `mcp`, `direct`, `proxy` or `fake` |
| `DARTS_MCP_URL` | none | placeholder | DARTS MCP URL; required for `mcp` |
| `DARTS_MCP_AUTH` | `databricks` | `databricks` | `databricks` sends OAuth; use `none` to send no token |
| `DARTS_TOOL_SUBMIT` | `darts_code_to_code_submit` | | MCP tool name override |
| `DARTS_TOOL_STATUS` | `darts_get_run_status` | | MCP tool name override |
| `DARTS_TOOL_RESULT` | `darts_get_run_result` | | MCP tool name override |
| `DARTS_BASE_URL` | mock URL | mock URL | REST base URL for `direct`; **replace with the real DARTS URL** |
| `DARTS_API_KEY` | none | | Bearer token for `direct` |
| `DARTS_CONNECTION` | `darts_conn` | `darts_conn` | Unity Catalog connection for `proxy` |
| `LLM_ENDPOINT` | none | `databricks-gpt-oss-120b` | Intent model; unset means keyword rules |
| `DARTS_SEND_RUN_ID` | `true` | `true` | Send the session's `run_id` on follow-up `POST /runs` |
| `DARTS_NEW_RUN_ID` | `""` | `""` | `run_id` sent on a new session's first query; empty = leave the field out (the mock would otherwise create a run named `0`) |
| `DARTS_RUN_ID_FIELD` | `run_id` | `run_id` | Form field name for it |
| `DARTS_FOLLOWUP_SEND_FILE` | `true` | `true` | Re-send the earlier code on follow-ups. **Set `false` once DARTS accepts a POST without a file** (today's mock rejects it) |
| `DARTS_DOWNLOAD_FILE_FIELD` | `DownloadFile` | `DownloadFile` | get_status flag that decides whether to call get_result (missing = true) |
| `DARTS_OPERATION_TYPE` | `CODE_TRANSFORM` | | `operation-type` sent to DARTS; empty = not sent |
| `DARTS_VOLUME_PATH` | `/Volumes/workspace/default/darts_artifacts` | same | Task 2 artifact Volume; empty = not stored, no download link |
| `DATABRICKS_WAREHOUSE_ID` | none | `""` | SQL warehouse for audit writes; empty = audit off |
| `DARTS_AUDIT_ENABLED` | `true` | | Set `false` to turn audit off |
| `DARTS_AUDIT_TABLE` | `workspace.darts.conversion_audit_log` | same | Session table |
| `DARTS_AUDIT_HISTORY_TABLE` | `workspace.darts.conversion_audit_log_history` | same | Event table |
| `DARTS_TOOL_WAIT_S` | `120` | `120` | Longest wait in one tool call before answering `processing` |
| `APP_PUBLIC_URL` | none | `""` | Base of the download link; empty = from the request |
| `DARTS_POLL_INTERVAL_S` | `3` | | Seconds between status checks |
| `DARTS_RUN_TIMEOUT_S` | `300` | | Longest wait in `DartsClient.convert()` (notebooks) |
| `DARTS_STARTUP_RETRY_S` | `90` | | Retry window for cold starts |
| `LOG_LEVEL` | `INFO` | `INFO` | Log level |
| `DATABRICKS_APP_PORT` | `8000` | | Listening port |
| `CORS_ORIGIN_REGEX` | Databricks domains (App 1); any HTTPS origin (App 2) | | Allowed browser origins |

App 2 sets its own `DARTS_TRANSPORT`, which defaults to `direct`.

## 9. Local development

Create an environment (PowerShell):

```powershell
python -m venv .venv
```

```powershell
.\.venv\Scripts\Activate.ps1
```

```powershell
pip install -r requirements.txt pytest
```

(or `pip install -e ".[dev]"`, which uses the dependency list in `pyproject.toml`)

Run the agent offline. Without `LLM_ENDPOINT`, it uses keyword rules:

```powershell
$env:DARTS_TRANSPORT = "fake"; python -m darts_agent.mcp_server
```

The server listens at `http://localhost:8000/mcp`. Try it with the MCP Inspector (needs Node.js):

```powershell
npx @modelcontextprotocol/inspector
```

For local runs without Databricks credentials, turn off the Volume (and audit stays off without a warehouse id):

```powershell
$env:DARTS_VOLUME_PATH = ""
```

The converted code still comes back in the response; there is just no zip link.

### The full MCP path locally

Terminal 1, the DARTS MCP mock on port 8001:

```powershell
$env:DARTS_TRANSPORT = "fake"; $env:DATABRICKS_APP_PORT = "8001"; python -m darts_mcp_mock.server
```

Terminal 2, the agent on port 8000:

```powershell
$env:DARTS_TRANSPORT = "mcp"; $env:DARTS_MCP_URL = "http://localhost:8001/mcp"; $env:DARTS_MCP_AUTH = "none"; python -m darts_agent.mcp_server
```

## 10. Deployment

Deployment uses the Databricks web UI only (no CLI). The full steps, the settings reference, permissions,
monitoring, data cleanup and Free Edition notes are in **[DEPLOYMENT.md](DEPLOYMENT.md)**. In short:

1. Put the code in a workspace folder (Git folder or imported zip).
2. Create the app `mcp-darts-convert` with the LLM endpoint and SQL warehouse as resources.
3. Run `sql/02_create_audit_tables.sql` with the app's service principal ID.
4. Set `DATABRICKS_WAREHOUSE_ID` (and `LLM_ENDPOINT`) in `app.yaml`, then **Deploy** from that folder.
5. Add the app as an MCP server in Genie Code, add the custom instruction, use Agent mode.

Variants: `DARTS_TRANSPORT=mcp` with the DARTS MCP mock app, or `proxy` through the Unity Catalog HTTP connection
(DEPLOYMENT.md section 12).

## 11. Testing

```powershell
python -m pytest -q
```

The tests use fakes (in-process DARTS, a temporary folder as the Volume, a recording audit executor), so they need no
external network or Databricks workspace.

| Area | Covered |
|---|---|
| REST client | Cold-start retry, `operation-type` and `run_id` fields, follow-up without a file, failed run, empty file, bounded wait, `DownloadFile` parsing, fake transport |
| Intent rules | Conversion, modification (only with an earlier run), unsupported; LLM content blocks |
| Post-processing | Unsafe zip entries skipped, syntax errors flagged |
| Session flow | New session sends no `run_id` + file; a `run_id` of "0" is refused and a stale "0" row is replaced; follow-up sends the session's `run_id` without a file; lookup from Delta after an app restart; re-sending the file for today's mock; DARTS returning a new `run_id`; `DownloadFile` false and true; FAILED skips get_result; processing then resume; Volume folder per turn; decline; missing source |
| Audit | Event sequence per outcome, `status_response` in both tables, lookup, SQL and timestamp formatting, disabled without warehouse, failures fall back to in-memory state |
| Interfaces | Single MCP tool, download route, ResponsesAgent, CORS allow and deny |
| MCP path | Round trip, unknown run, full graph over MCP including a follow-up |

**Not covered:** LLM classification, the Unity Catalog proxy, loading from `source_path`, the Files API and SQL
warehouse against a real workspace, and whether Genie Code renders the download link.

> The full suite has **not been run** yet: the machine used did not have the dependencies installed (Python 3.14).
> The Volume and audit code was exercised directly with the standard library only.

## 12. Error handling and logging

- A failing node sets `error`; the graph then goes to `respond`, which returns `Conversion failed: ...`.
- Retries: HTTP 502, 503, 504 and some connection errors, with backoff of 2, 4, 8, then 10 s, for up to 90 s.
  This is in the REST client; on the `mcp` path, the mock App does the retrying.
- A run still going after `DARTS_TOOL_WAIT_S` is not an error: the answer is `processing` with the `run_id`.
- Audit writes and saving `final_response.json` are best effort: failures are logged, the answer is unaffected.
- Logs are JSON lines with `ts`, `level`, `logger`, `msg`, and when relevant `run_id`, `thread_id`, `node`, `status`,
  `duration_ms` and `exc`.

## 13. Security

| Topic | Current behaviour |
|---|---|
| Identity | The App uses **its own service principal**, not the user's identity. Someone with CAN USE can read any `source_path` the service principal can. The user's email is recorded as `caller` |
| Downloads | `GET /download/<run_id>/<request_id>` needs only App access (CAN USE) and the run id; run ids are random UUIDs but not tied to a user |
| DARTS credentials | None for the mock. `proxy` keeps them in Unity Catalog; `direct` reads `DARTS_API_KEY` |
| Data leaving Databricks | Source code and instructions go to DARTS, today a **public third-party-hosted mock without authentication**. Do not send confidential code |
| Generated code | Compiled for a syntax check, never executed |
| Zip handling | `..`, absolute and drive-letter entries are skipped; sizes are not checked |
| Audit data | `instruction` and `result` hold source-derived text and generated code; restrict SELECT on the tables accordingly |
| CORS | App 1: Databricks domains. App 2: any HTTPS origin, with credentials |
| Conversations | Not tied to a user; anyone who has a `chat_session_id` can continue that session's run |

## 14. Known issues and limitations

Found by reading the code. Items marked ✔ were also reproduced by running the relevant logic.

### Behaviour

| # | Issue | Effect | Suggested fix |
|---|---|---|---|
| 1 | ~~`app.yaml` comment called `mcp` the default~~ **Resolved 2026-12-14:** `direct` is the deployed setup; the comment now says so. Set `mcp` only when using the DARTS MCP mock app | | |
| 2 | ~~LLM content blocks parsed incorrectly~~ **Resolved 2026-12-07:** text blocks are extracted first | One text block: every request is **declined**. Reasoning plus text: falls back to rules. Depends on what the endpoint returns, so check `databricks-gpt-oss-120b` | Extract the text blocks before parsing |
| 3 | ~~Saving to the workspace fails the result~~ | **Resolved 2026-12-03:** no workspace saving. A Volume write failure still fails the turn | Return files with a warning |
| 4 | Instructions always mention PySpark functions | Odd for non-PySpark targets. (**Partly resolved:** `target_language` now defaults to empty, so detection applies) | Tailor instructions per target |
| 5 | ✔ Keyword rules match `sql` before `databricks_sql` | "Oracle SQL to Databricks SQL" becomes `sql -> sql` | Match longest alias first |
| 6 | ~~Absolute zip paths~~ | **Resolved:** rejected | |
| 7 | ✔ Keyword rules accept any request containing a conversion verb | "Transform my sales data into a dashboard" is classified as a conversion | Require a language or code |
| 8 | ~~`get_conversion_status` in fake mode~~ | **Resolved:** tool removed; resume uses the graph's shared client | |
| 9 | A POST that times out while reading is retried | DARTS may receive duplicate runs | Use an idempotency key if DARTS offers one |
| 10 | `httpx.ConnectTimeout` is not in the retried errors | Fails at once instead of retrying | Catch `httpx.TransportError` |
| 11 | ~~Subfolders in the zip~~ | **Resolved:** parents are created (local) or by the Files API | |
| 12 | `load_source` runs before intent detection | A non-conversion request without code gives "No source code" instead of a decline | Detect intent first |
| 13 | ~~`output_folder` persists~~ | **Resolved:** parameter removed | |
| 14 | Memory is in-process and never trimmed | Lost on restart; grows over time | Lakebase or Postgres checkpointer |
| 15 | ~~`convert_code` blocks until DARTS finishes~~ | **Resolved:** answers `processing` after `DARTS_TOOL_WAIT_S`; resume with `run_id`. Tune the wait to Genie's timeout | |
| 16 | ~~No way to fetch results later~~ | **Resolved:** `convert_code` with `run_id` returns the result | |

### Packaging and environment

| # | Item |
|---|---|
| 17–21 | ~~README test counts, proxy wording, open items, Free Edition table, missing dependencies in `pyproject.toml`~~ **Resolved 2026-12-14:** README rewritten, deployment moved to DEPLOYMENT.md, `pyproject.toml` lists the dependencies |
| 22 | Whether Genie Code shows the markdown download link as clickable is unverified; the URL is also in `artifacts.download_url` |
| 24 | Today's mock requires a file on every POST, so follow-ups re-send the code (`DARTS_FOLLOWUP_SEND_FILE=true`). Since 2026-12-09 it uses any `run_id` it receives as the run's id (so `run_id=0` created a run named `0`); the agent therefore sends no `run_id` for a new run and refuses a `0` reply. If DARTS ever returns a different `run_id` for a follow-up, the agent polls that one (`darts_run_id`) but keeps sending the first `run_id` |
| 25 | `chat_session_id` is Genie Code's thread id, which Genie Code's model passes because the tool description and custom instruction ask it to. It is model-supplied, not a platform header, so check `session_id_source` in the response and the logs (a warning is logged when it is missing) |
| 26 | If the warehouse is down, the run_id lookup falls back to in-memory state, which is lost on restart: a follow-up then starts a new run |
| 23 | Resuming a run in a **different** conversation works, but the earlier instruction is not in that thread, so its audit row uses the resume request text |

## 15. Extending the project

**Switch to the real DARTS MCP server:** set `DARTS_TRANSPORT=mcp` and `DARTS_MCP_URL`, override `DARTS_TOOL_*` if the
names differ, and remove App 2. The tools must accept the same arguments and return compatible fields (section 6);
otherwise adapt `DartsMcpClient`. A server outside Databricks will also need a different authentication method.

**Add a capability** (for example code-to-test): add it to `CAPABILITY_BY_INTENT`, extend `SYSTEM_PROMPT` and the rules,
update the `code_conversion` checks in `graph.py`, add the DARTS call, revise the `convert_code` docstring or add a
tool, then add tests.

**Add a language:** extend `LANG_ALIASES` and, if you want syntax checks for it, `unzip_result`.

**Real DARTS session id:** if real DARTS returns a `session_id` besides `run_id`, add it to `metadata` in
`do_postprocess` (graph.py) and to the response; the Volume already keys folders by `run_id`.

**Persist conversations:** pass a checkpointer to `build_graph(checkpointer=...)`.

**Before production:** on-behalf-of-user authentication, authenticated DARTS, persistent memory, input size limits,
tighter CORS on any remaining mock, and semantic validation of the converted code.

## 16. Troubleshooting

| Symptom | Likely cause | Action |
|---|---|---|
| `ModuleNotFoundError: httpx` or `mcp` | Dependencies missing | `pip install -r requirements.txt` |
| `DARTS_MCP_URL is not set` | `mcp` transport without a URL | Set the URL or change transport |
| App 2 gets no traffic | `DARTS_TRANSPORT=direct` | Set `mcp` (issue 1) |
| Every request is declined | LLM response format | Unset `LLM_ENDPOINT` to use rules (issue 2) |
| "MCP server could not be added" | CORS or App permissions | Check `CORS_ORIGIN_REGEX`, CAN USE, and that the App is running |
| 503, "DARTS not ready" in logs | Mock is waking up | Wait about a minute |
| HTTP 415 | JSON sent to `POST /runs` | Use multipart |
| `postprocess failed` | No Volume access, or Volume missing | Run `sql/02_create_audit_tables.sql` and its grants, or set `DARTS_VOLUME_PATH=""` |
| No rows in audit tables | `DATABRICKS_WAREHOUSE_ID` empty, or no grants | Set it; grant MODIFY and warehouse CAN USE; check App logs for `audit statement failed` |
| Download link gives 404 | Volume disabled, or run not completed | Check `DARTS_VOLUME_PATH` and the run's folder in the Volume |
| Download link points to the wrong host | Proxy headers differ | Set `APP_PUBLIC_URL` |
| `status: processing` | DARTS slower than `DARTS_TOOL_WAIT_S` | Call `convert_code` again with `resume_run_id` |
| "No source code provided" | No code, path or earlier run for this chat | Pass `source_code`, or the same `chat_session_id` |
| Follow-up starts a new run | Genie Code didn't pass its thread id (`session_id_source: generated`), or the lookup failed | Re-add the connector so Genie Code sees the new tool description; check the custom instruction; check logs for `audit statement failed` |
| Follow-up fails with 400 "file attachment is required" | `DARTS_FOLLOWUP_SEND_FILE=false` against today's mock | Set it to `true` |
| Follow-up is declined | Not recognised as a change request | Name the change ("use window functions", "rename ..."); check `LLM_ENDPOINT` |
| Conversation forgotten | App restarted | Resend the code |
| Output unrelated to the input | The mock's canned response | Expected until real DARTS is connected |

## 17. Glossary

| Term | Meaning |
|---|---|
| **DARTS** | The code-generation service this agent calls; this project uses its Code to Code capability |
| **Genie Code** | The Databricks assistant where the user chats |
| **MCP** | Model Context Protocol, a standard for exposing tools to AI agents |
| **LangGraph** | Library for building agent workflows as graphs |
| **ResponsesAgent** | MLflow interface for agents on Databricks |
| **Unity Catalog HTTP connection** | Governed connection to an external HTTP service |
| **Service principal** | The non-human identity an App runs as |
| **Cold start** | Delay while an idle hosted service wakes up |
| **UC Volume** | Unity Catalog storage for files; here it holds each run's artifacts |
| **SQL warehouse** | Databricks SQL compute; the App uses it to write the audit tables |
