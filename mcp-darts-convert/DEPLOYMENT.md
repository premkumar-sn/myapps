# Deployment and operations guide

How to deploy the DARTS conversion agent (`mcp-darts-convert`) to Databricks Apps and connect it to Genie Code
using only the Databricks web UI, then check it and keep it running. For how the code works, see
[PROJECT_DOCUMENTATION.md](PROJECT_DOCUMENTATION.md).

## Contents

1. [What gets deployed](#1-what-gets-deployed)
2. [Prerequisites](#2-prerequisites)
3. [First deployment](#3-first-deployment)
4. [Connect Genie Code](#4-connect-genie-code)
5. [Check that it works](#5-check-that-it-works)
6. [Deploying a new version](#6-deploying-a-new-version)
7. [Settings (`app.yaml`)](#7-settings-appyaml)
8. [Permissions](#8-permissions)
9. [Monitoring: logs, tables, Volume](#9-monitoring-logs-tables-volume)
10. [Data cleanup](#10-data-cleanup)
11. [Switching to the real DARTS API](#11-switching-to-the-real-darts-api)
12. [Optional setups](#12-optional-setups)
13. [Databricks Free Edition notes](#13-databricks-free-edition-notes)
14. [Troubleshooting](#14-troubleshooting)

---

## 1. What gets deployed

```
Genie Code (Agent mode)
   │  MCP: tool convert_code(request, chat_session_id, source_code, ...)
   ▼
Databricks App "mcp-darts-convert"   (this repo, app.yaml at the root)
   │  POST /runs  →  GET /runs/{run_id} (poll)  →  GET /runs/{run_id}/result
   ▼
DARTS REST API   (today: mock at https://mockapi-3gez.onrender.com/api/v1)

The app also uses:
  • a model serving endpoint (intent detection)              LLM_ENDPOINT
  • a UC Volume (zip, extracted files, JSON responses)        DARTS_VOLUME_PATH
  • two Delta tables written through a SQL warehouse          DATABRICKS_WAREHOUSE_ID
```

| Object | Name | Created by |
|---|---|---|
| Databricks App | `mcp-darts-convert` | Apps UI (step 3.3) |
| UC Volume | `workspace.default.darts_artifacts` | `sql/02_create_audit_tables.sql` |
| Session table (one row per Genie Code thread, holds the `run_id`) | `workspace.darts.conversion_audit_log` | same script |
| Event table (one row per event) | `workspace.darts.conversion_audit_log_history` | same script |
| Model serving endpoint | `databricks-gpt-oss-120b` (or any chat endpoint) | already in the workspace |
| SQL warehouse | e.g. *Serverless Starter Warehouse* | already in the workspace |

---

## 2. Prerequisites

- A Databricks workspace with **Databricks Apps** and **Genie Code** (Agent mode, MCP connectors) enabled.
- Permission to create apps, run SQL in the SQL editor, and create a schema and Volume in the `workspace` catalog.
- A **chat model serving endpoint** listed under **Serving** (the default is `databricks-gpt-oss-120b`).
- A **SQL warehouse** you can use.
- The app must be able to reach the DARTS API over HTTPS (see [Free Edition notes](#13-databricks-free-edition-notes)).

Nothing has to be installed on your computer.

---

## 3. First deployment

### 3.1 Put the code in the workspace

**Option A: Git folder (recommended once the code is in a repo)**

1. **Workspace → Home → Create → Git folder**.
2. Paste the repository URL (`https://github.com/premkumar-sn/myapps`), then **Create Git folder**. For a private repo, first link your Git account under
   **Settings → Linked accounts**.
3. The repo appears as `/Workspace/Users/<your-email>/myapps`. This app is its `mcp-darts-convert` subfolder, so
   the app's folder is `/Workspace/Users/<your-email>/myapps/mcp-darts-convert`. Updating later is
   **⋮ → Git… → Pull** on the `myapps` folder.

**Option B: import a zip**

1. Zip the project folder on your computer, leaving out `.venv`, `__pycache__` and `.pytest_cache`.
2. **Workspace → Home → ⋮ → Import**, then drag in the zip.
3. Open the imported folder and check that the `.py` files open as plain files, not notebooks with cells. If they
   became notebooks, delete the folder and drag in the unzipped folder instead.

Either way, the folder must have `app.yaml` and `requirements.txt` at its top level.

### 3.2 Find the SQL warehouse ID

**SQL Warehouses** → open your warehouse → copy the **ID** from the Overview tab, or from the URL
(`/sql/warehouses/<ID>`).

### 3.3 Create the app

1. **Compute → Apps → Create app → Create a custom app**.
2. Name: `mcp-darts-convert`.
3. **App resources** (you can also add these later under **Edit**):
   - **Serving endpoint**: `databricks-gpt-oss-120b` (or your endpoint), permission **Can query**.
   - **SQL warehouse**: the warehouse from 3.2, permission **Can use**.
4. **Create**. Don't deploy yet.
5. Open the app's **Authorization** (or Overview) tab and copy the **service principal client ID**
   (it looks like `1a2b3c4d-…`). You need it in 3.4.

### 3.4 Create the Volume and audit tables

1. Open `sql/02_create_audit_tables.sql` from the workspace folder and copy all of it.
2. **SQL Editor → new query**, paste it.
3. Replace every `<app-service-principal-application-id>` with the client ID from 3.3, keeping the backticks:
   `` `1a2b3c4d-…` ``.
4. Pick your warehouse and click **Run all**. The script is safe to re-run.
5. Check in **Catalog**: `workspace → default → Volumes → darts_artifacts`, and `workspace → darts` with
   `conversion_audit_log` and `conversion_audit_log_history`.

If the tables already existed from an earlier version, also run the commented `ALTER TABLE … ADD COLUMNS` lines
for any column they don't have yet (`request_id`, `status_response`).

### 3.5 Edit `app.yaml`

Open `app.yaml` in the workspace folder and set:

| Setting | Value |
|---|---|
| `DATABRICKS_WAREHOUSE_ID` | The warehouse ID from 3.2 (replace `<sql-warehouse-id>`). Left as the placeholder or empty, no audit rows are written and follow-ups rely on the app's memory only |
| `LLM_ENDPOINT` | The serving endpoint you added in 3.3. Empty = keyword rules only |
| `DARTS_BASE_URL` | Leave as the mock URL until the real DARTS API is available |

Leave everything else at its default; [section 7](#7-settings-appyaml) explains each setting.

### 3.6 Deploy

1. On the app page click **Deploy**.
2. Source code path: the app's folder from 3.1, e.g. `/Workspace/Users/<your-email>/myapps/mcp-darts-convert`
   (Git folder) or `/Workspace/Users/<your-email>/darts-convert-agent` (imported zip).
3. **Deploy**, and wait for **Running** (2–5 minutes; the first deploy installs `requirements.txt`).
4. **Logs** tab: look for `starting MCP server on :8000/mcp (CORS enabled)`.
   - `audit logging disabled (set DATABRICKS_WAREHOUSE_ID to enable)` means the warehouse ID isn't set.
   - A traceback means the app failed to start; see [Troubleshooting](#14-troubleshooting).

### 3.7 Give users access

App page → **Permissions** → add the POC users (or a group) with **Can use**. Genie Code connects to the app as
the signed-in user, so users without this permission can't use the tool.

---

## 4. Connect Genie Code

1. Open the Genie Code panel → **⋮ → Customizations → Connectors**.
2. **Add MCP server → From your organization** → pick `mcp-darts-convert`. It lists one tool: `convert_code`.
3. **Customizations → Instructions**, add:

   > When I ask to convert or migrate existing code to another language (for example SQL to PySpark), or ask for changes to code converted earlier in this chat, use the convert_code tool from mcp-darts-convert. Always pass your current Genie Code thread id as chat_session_id, unchanged, on every call in this thread. Pass the full code as source_code the first time; omit it for follow-up changes. Show me the tool's message, including the download link. If it returns status "processing", call it again with resume_run_id. For anything else, don't use that tool.

4. Switch Genie Code to **Agent mode**.

After every deployment that changes the tool's arguments or description, remove and re-add the connector and start
a **new thread**; Genie Code keeps the tool definition it loaded earlier.

---

## 5. Check that it works

1. **Wake the mock** (Render free tier sleeps): open `https://mockapi-3gez.onrender.com/api/v1/runs/x` in a browser
   until it shows `Run 'x' not found`.
2. **New conversion**, in a new Genie Code thread:

   > Convert this SQL to PySpark: SELECT department_id, COUNT(employee_id) AS employee_count, AVG(salary) AS average_salary FROM employees GROUP BY department_id

3. **Follow-up** in the same thread:

   > Now rename the output columns to snake_case

4. **Something that isn't a conversion**: *"Explain what this SQL does"*. Genie Code should answer itself.

| Check | Where | Expected |
|---|---|---|
| Answer | Genie Code | PySpark code, "syntax OK", and a **Download the converted code (zip)** link (unless DARTS reports `DownloadFile` false) |
| Download | Click the link | A zip downloads; the browser may ask you to sign in to the app first |
| Logs | App → Logs | `convert_code called`, `session …: no run yet`, `DARTS run submitted`, `run COMPLETED`, `stored result in …` |
| Session table | SQL editor | One row for the thread; `run_id` is a UUID from DARTS (never `0`) and stays the same after the follow-up |
| Event table | SQL editor | `SUBMITTED` and `COMPLETED` rows for both queries, all with the same `run_id` |
| Volume | Catalog → `darts_artifacts` | `<run_id>/session_metadata.json` and one `<request_id>/` folder per query |

```sql
SELECT genie_session_id, run_id, status, last_submitted_at, last_completed_at
FROM workspace.darts.conversion_audit_log ORDER BY updated_at DESC;

SELECT created_at, genie_session_id, run_id, event_type, status, instruction, error_message
FROM workspace.darts.conversion_audit_log_history ORDER BY created_at DESC;
```

---

## 6. Deploying a new version

1. Update the code in the workspace folder: **⋮ → Git… → Pull** (Git folder), or import the new zip
   (rename the old folder first, e.g. `-old`, so you can roll back).
2. If you imported a new copy, re-apply your `app.yaml` values (warehouse ID, LLM endpoint).
3. If the release notes mention new table columns, run the matching `ALTER TABLE` lines from
   `sql/02_create_audit_tables.sql`.
4. App page → **Deploy** → check the source code path → **Deploy** → wait for **Running** → check the Logs.
5. If the tool's arguments or description changed: remove and re-add the connector in Genie Code and start a new
   thread.

**Roll back**: deploy again from the previous folder (or check out the previous commit in the Git folder).

---

## 7. Settings (`app.yaml`)

All settings are environment variables in `app.yaml` (`env:` list). Changing one needs a redeploy.
"Default" is the value used when the variable is not set at all.

### DARTS connection

| Variable | Default | In `app.yaml` | Purpose |
|---|---|---|---|
| `DARTS_TRANSPORT` | `mcp` | `direct` | How the agent reaches DARTS: `direct` (REST at `DARTS_BASE_URL`), `mcp` (MCP server at `DARTS_MCP_URL`), `proxy` (REST via UC connection), `fake` (in-process stand-in, no network) |
| `DARTS_BASE_URL` | mock URL | mock URL | DARTS REST base URL (`direct`). **Change this to point at the real DARTS API** |
| `DARTS_API_KEY` | none | | Bearer token for `direct`, if DARTS needs one |
| `DARTS_OPERATION_TYPE` | `CODE_TRANSFORM` | | `operation-type` form field on `POST /runs`; empty = not sent |
| `DARTS_MCP_URL` | none | placeholder | DARTS MCP server URL + `/mcp` (`mcp` transport only) |
| `DARTS_MCP_AUTH` | `databricks` | `databricks` | `databricks` sends the app's OAuth token to the MCP server; `none` sends nothing |
| `DARTS_TOOL_SUBMIT` / `_STATUS` / `_RESULT` | `darts_code_to_code_submit` / `darts_get_run_status` / `darts_get_run_result` | | DARTS MCP tool names (`mcp` transport only) |
| `DARTS_CONNECTION` | `darts_conn` | `darts_conn` | UC HTTP connection name (`proxy` transport only) |

### Session flow (one DARTS run per Genie Code thread)

| Variable | Default | In `app.yaml` | Purpose |
|---|---|---|---|
| `DARTS_SEND_RUN_ID` | `true` | `true` | Send the thread's `run_id` on follow-up `POST /runs` |
| `DARTS_NEW_RUN_ID` | empty | `""` | `run_id` sent on a thread's first query. Empty = field left out so DARTS assigns one. (The mock uses whatever it receives as the run's id, so `0` would create a run named `0`.) |
| `DARTS_RUN_ID_FIELD` | `run_id` | `run_id` | Form field name for the run id |
| `DARTS_FOLLOWUP_SEND_FILE` | `true` | `true` | Re-send the earlier code on follow-ups. Set `false` once DARTS accepts a follow-up `POST` without a file |
| `DARTS_DOWNLOAD_FILE_FIELD` | `DownloadFile` | `DownloadFile` | get_status flag deciding whether to call get_result. Any casing or `download_file` is accepted; missing = true |

### Timing

| Variable | Default | Purpose |
|---|---|---|
| `DARTS_TOOL_WAIT_S` | `120` | Longest one `convert_code` call waits for DARTS before answering `processing` (Genie Code then calls again with `resume_run_id`). Keep it below Genie Code's tool timeout |
| `DARTS_POLL_INTERVAL_S` | `3` | Seconds between status checks |
| `DARTS_STARTUP_RETRY_S` | `90` | How long to retry 502/503/504 and connection errors (Render cold start) |
| `DARTS_RUN_TIMEOUT_S` | `300` | Longest wait in `DartsClient.convert()` (notebook use) |

### Storage and audit

| Variable | Default | In `app.yaml` | Purpose |
|---|---|---|---|
| `DARTS_VOLUME_PATH` | `/Volumes/workspace/default/darts_artifacts` | same | Where run artifacts are stored. Empty = nothing stored and no download link |
| `DATABRICKS_WAREHOUSE_ID` | none | `<sql-warehouse-id>` | SQL warehouse for audit writes and the `run_id` lookup. Placeholder or empty = audit off |
| `DARTS_AUDIT_ENABLED` | `true` | | `false` turns audit off even with a warehouse set |
| `DARTS_AUDIT_TABLE` | `workspace.darts.conversion_audit_log` | same | Session table |
| `DARTS_AUDIT_HISTORY_TABLE` | `workspace.darts.conversion_audit_log_history` | same | Event table |

### Agent and server

| Variable | Default | In `app.yaml` | Purpose |
|---|---|---|---|
| `LLM_ENDPOINT` | none | `databricks-gpt-oss-120b` | Chat endpoint for intent detection. Empty = keyword rules. If the endpoint fails, the agent falls back to the rules |
| `APP_PUBLIC_URL` | none | `""` | Base URL of the zip download link. Empty = taken from the incoming request. Set it to the app URL if links point to the wrong host |
| `LOG_LEVEL` | `INFO` | `INFO` | `DEBUG` for more detail |
| `CORS_ORIGIN_REGEX` | Databricks domains | | Browser origins allowed to call `/mcp` |
| `DATABRICKS_APP_PORT` | `8000` | | Set by Databricks Apps; don't change |

---

## 8. Permissions

| Who | Permission | On | How |
|---|---|---|---|
| App service principal | Can query | LLM serving endpoint | App resource (3.3) |
| App service principal | Can use | SQL warehouse | App resource (3.3) |
| App service principal | USE CATALOG / USE SCHEMA | `workspace`, `workspace.default`, `workspace.darts` | `sql/02_create_audit_tables.sql` |
| App service principal | READ VOLUME, WRITE VOLUME | `workspace.default.darts_artifacts` | same script |
| App service principal | SELECT, MODIFY | both audit tables | same script |
| App service principal | Read | any workspace/Volume file passed as `source_path` | Grant on that file or folder |
| POC users | Can use | the app | App → Permissions (3.7) |

The app calls DARTS as its own service principal, not as the signed-in user. The signed-in user's email (from the
`X-Forwarded-Email` header Databricks adds) is recorded as `caller` in the audit tables.

---

## 9. Monitoring: logs, tables, Volume

**App logs** (App → **Logs**). Useful searches:

| Search | Shows |
|---|---|
| `convert_code called` | Each tool call, with the Genie Code thread id |
| `without a Genie thread id` | Genie Code didn't pass `chat_session_id` (a new id was generated) |
| `session ` | Run lookup: `run <id> (delta)`, `(memory)` or `no run yet` |
| `intent=` | Detected intent and languages |
| `DARTS run submitted` | The `run_id` DARTS returned |
| `run COMPLETED` / `run FAILED` | Polling result |
| `stored result in` | Zip saved and extracted in the Volume |
| `audit` | Audit write problems |
| `503` on `serving-endpoints` | LLM endpoint busy; retried, then keyword rules |

**What Genie Code received**: the `result` column of `conversion_audit_log_history`, or `final_response.json` in
the Volume. **What DARTS reported**: the `status_response` column or `status_response.json`.

**Volume layout**

```
/Volumes/workspace/default/darts_artifacts/
  <run_id>/
    session_metadata.json          run_id, chat_session_id, caller, latest status
    <request_id>/                  one folder per convert_code call
      status_response.json         DARTS get_status response
      response.zip                 DARTS get_result zip (only if DownloadFile is true)
      extracted/…                  files from the zip
      final_response.json          what was returned to Genie Code
```

The download link `https://<app-url>/download/<run_id>/<request_id>` streams `response.zip` from that folder.

---

## 10. Data cleanup

To start from a clean state (for example before a demo). This deletes all audit history:

```sql
TRUNCATE TABLE workspace.darts.conversion_audit_log;
TRUNCATE TABLE workspace.darts.conversion_audit_log_history;
```

Remove rows from one Genie Code thread only:

```sql
DELETE FROM workspace.darts.conversion_audit_log         WHERE genie_session_id = '<thread-id>';
DELETE FROM workspace.darts.conversion_audit_log_history WHERE genie_session_id = '<thread-id>';
```

Clearing the session table makes the next query in an open thread start a **new** DARTS run, unless the app
still has that thread in memory (it does until it restarts). Volume files can be deleted in **Catalog →
darts_artifacts**.

---

## 11. Switching to the real DARTS API

1. Set `DARTS_BASE_URL` in `app.yaml` to the real API's base URL (the part before `/runs`).
2. If it needs a token, set `DARTS_API_KEY` (better: route it through the UC connection, `DARTS_TRANSPORT=proxy`,
   so the key stays in a secret).
3. Confirm with the DARTS team and adjust:
   - the run id field name → `DARTS_RUN_ID_FIELD`;
   - what a new run sends → `DARTS_NEW_RUN_ID` (empty, or `0` if they require it and return a real id);
   - whether follow-ups need the file → `DARTS_FOLLOWUP_SEND_FILE`;
   - the download flag name → `DARTS_DOWNLOAD_FILE_FIELD`;
   - `operation-type` value → `DARTS_OPERATION_TYPE`.
4. Redeploy and run the checks in [section 5](#5-check-that-it-works).

If DARTS ships an MCP server instead, set `DARTS_TRANSPORT=mcp`, `DARTS_MCP_URL`, and the `DARTS_TOOL_*` names.

---

## 12. Optional setups

**DARTS MCP mock app** (`DARTS_TRANSPORT=mcp`). Wraps the mock REST API as MCP tools so the agent talks MCP end to
end.
1. Make a workspace folder containing `darts_agent/`, `darts_mcp_mock/` and `requirements.txt`, and copy
   `darts_mcp_mock/app.yaml` into it as `app.yaml`.
2. Create and deploy an app `mcp-darts-mock` from that folder.
3. In the main `app.yaml`: `DARTS_TRANSPORT=mcp`, `DARTS_MCP_URL=https://<mock-app-url>/mcp`.
4. Give the main app's service principal **Can use** on `mcp-darts-mock`, then redeploy the main app.

**Unity Catalog HTTP connection** (`DARTS_TRANSPORT=proxy`). Keeps the DARTS URL and key in Unity Catalog.
1. Create secret scope `darts` with key `api_key` (any placeholder for the mock).
2. Run `sql/01_create_darts_connection.sql` with the app's service principal ID filled in.
3. Run `notebooks/01_spike_uc_proxy.py` to check that multipart upload and zip download work through the proxy.
4. Set `DARTS_TRANSPORT=proxy` and redeploy.

**Run the agent in a notebook** before deploying: `notebooks/02_test_agent_in_notebook.py` (open it from the Git
folder; set the warehouse ID in its second cell).

---

## 13. Databricks Free Edition notes

| Limit | Effect | What to do |
|---|---|---|
| Apps stop 24 hours after they start | Genie Code calls fail | Start the app again before a demo (App page → **Start**) |
| At most 3 apps | Enough: 1 app (2 with the MCP mock) | |
| Outbound internet limited | The app may not reach DARTS | The mock URL works on the current workspace; for other hosts check the Logs for connection errors. `DARTS_TRANSPORT=fake` runs without network |
| Shared, rate-limited model endpoints | Occasional `503` from the LLM | Handled: retried, then keyword rules. Set `LLM_ENDPOINT` empty to skip the LLM |
| Non-commercial use only | Not for client work | Use a company workspace for client demos |

---

## 14. Troubleshooting

| What you see | Cause and fix |
|---|---|
| App doesn't reach **Running** | Logs show the error: a missing package (check `requirements.txt`) or an `app.yaml` syntax error |
| Genie Code doesn't list `convert_code` | Re-add the connector (section 4); check the app is **Running** and you have **Can use** |
| "Action denied … requires passing the Genie Code thread id" | Genie Code's own check against the instruction. Re-add the connector, start a new thread, retry. Check the deployed `mcp_server.py` has the `chat_session_id` argument |
| `session_id_source: generated` in the response | Genie Code didn't pass its thread id; follow-ups won't find the run. Check the instruction text (section 4) |
| `run_id` is `0` in the tables | Old code version. Redeploy; the new code never sends or stores `0` and replaces old `0` rows |
| Follow-up starts a new run | The warehouse ID is not set (lookup falls back to memory, lost on restart), or a different thread id was passed |
| `DARTS returned run_id '0' …` error | `DARTS_NEW_RUN_ID` is `0` and DARTS echoed it back; set it to empty |
| `processing` answer | DARTS took longer than `DARTS_TOOL_WAIT_S`. Ask Genie Code to get the result; it calls `convert_code` with `resume_run_id` |
| "no result file (DownloadFile = false)" | DARTS's status said not to download. Check `status_response` in the event table |
| `postprocess failed` | Volume missing or not granted: re-run `sql/02_create_audit_tables.sql` |
| No audit rows | Warehouse ID missing, warehouse not an app resource, or grants missing. Logs show `audit statement failed` |
| Download link opens the wrong host or fails | Set `APP_PUBLIC_URL` to the app URL and redeploy. The user needs **Can use** on the app |
| `503` from the DARTS mock for ~1 minute | Render cold start; retried automatically for `DARTS_STARTUP_RETRY_S` |
| `503` from `serving-endpoints/chat/completions` | LLM endpoint busy; the agent falls back to keyword rules |
