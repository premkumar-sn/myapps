-- Task 2: Unity Catalog Volume for run artifacts + audit tables.
-- Same objects as darts_integration_poc.ipynb (cells 2, 10-13), with request_id folded into the CREATE.
-- Safe to re-run.

-- Volume: <volume>/<run_id>/session_metadata.json
--         <volume>/<run_id>/<request_id>/{status_response.json, response.zip, extracted/, final_response.json}
CREATE VOLUME IF NOT EXISTS workspace.default.darts_artifacts;

CREATE SCHEMA IF NOT EXISTS workspace.darts;

-- One row per chat session: its DARTS run_id, latest status and get_status response
-- (MERGE on genie_session_id). The agent reads run_id from here at the start of every turn:
-- no row -> new run (no run_id sent; DARTS assigns one); row found -> follow-up on that run_id.
CREATE TABLE IF NOT EXISTS workspace.darts.conversion_audit_log (
    genie_session_id  STRING,
    run_id            STRING,
    caller            STRING,
    status            STRING,
    last_submitted_at TIMESTAMP,
    last_completed_at TIMESTAMP,
    created_at        TIMESTAMP,
    updated_at        TIMESTAMP,
    request_id        STRING,
    status_response   STRING   -- latest get_status response (JSON)
)
USING DELTA;

-- One row per event: SUBMITTED, then COMPLETED / FAILED / PROCESSING / DECLINED.
-- status_response holds the DARTS get_status (or submit) response; result holds the curated
-- JSON response the agent returned to Genie Code.
CREATE TABLE IF NOT EXISTS workspace.darts.conversion_audit_log_history (
    event_id         STRING,
    genie_session_id STRING,
    run_id           STRING,
    caller           STRING,
    instruction      STRING,
    status           STRING,
    event_type       STRING,
    submitted_at     TIMESTAMP,
    completed_at     TIMESTAMP,
    result           STRING,
    error_message    STRING,
    created_at       TIMESTAMP,
    request_id       STRING,
    status_response  STRING
)
USING DELTA;

-- If the tables already exist (from the notebook or an earlier version of this script), add the
-- missing columns once. Run only the lines for columns the table does not have yet:
-- ALTER TABLE workspace.darts.conversion_audit_log         ADD COLUMNS (request_id STRING);
-- ALTER TABLE workspace.darts.conversion_audit_log_history ADD COLUMNS (request_id STRING);
-- ALTER TABLE workspace.darts.conversion_audit_log         ADD COLUMNS (status_response STRING);
-- ALTER TABLE workspace.darts.conversion_audit_log_history ADD COLUMNS (status_response STRING);

-- Grants for the agent App's service principal (application id from the App page).
GRANT USE CATALOG ON CATALOG workspace TO `<app-service-principal-application-id>`;
GRANT USE SCHEMA ON SCHEMA workspace.default TO `<app-service-principal-application-id>`;
GRANT READ VOLUME, WRITE VOLUME ON VOLUME workspace.default.darts_artifacts TO `<app-service-principal-application-id>`;
GRANT USE SCHEMA ON SCHEMA workspace.darts TO `<app-service-principal-application-id>`;
GRANT SELECT, MODIFY ON TABLE workspace.darts.conversion_audit_log TO `<app-service-principal-application-id>`;
GRANT SELECT, MODIFY ON TABLE workspace.darts.conversion_audit_log_history TO `<app-service-principal-application-id>`;
-- Also give the service principal CAN USE on the SQL warehouse (UI: SQL Warehouses -> Permissions),
-- or add the warehouse as an App resource.

-- Handy queries
-- SELECT * FROM workspace.darts.conversion_audit_log ORDER BY updated_at DESC;
-- SELECT event_type, status, run_id, submitted_at, completed_at, error_message
--   FROM workspace.darts.conversion_audit_log_history WHERE genie_session_id = '<id>' ORDER BY created_at;
