-- Register DARTS (mock) as a Unity Catalog HTTP connection.
-- Run as a metastore admin or a user with CREATE CONNECTION.
-- The mock API has no auth; a bearer token is still required by the connection type,
-- so store a placeholder secret now and replace it when DARTS issues real keys.

CREATE CONNECTION IF NOT EXISTS darts_conn TYPE HTTP
OPTIONS (
  host 'https://mockapi-3gez.onrender.com',
  port '443',
  base_path '/api/v1',
  bearer_token secret('darts', 'api_key')
);

-- Grant to the Databricks App's service principal (find its application ID on the app's page)
GRANT USE CONNECTION ON CONNECTION darts_conn TO `<app-service-principal-application-id>`;

-- Optional SQL http_request smoke test. NOTE: this is expected to FAIL against the
-- current mock with HTTP 415, because the mock only accepts multipart/form-data and
-- http_request sends JSON. SQL access needs a JSON variant of POST /runs (see README).
SELECT http_request(
  conn   => 'darts_conn',
  method => 'POST',
  path   => '/runs',
  json   => to_json(named_struct(
              'instructions', 'Convert this SQL to PySpark',
              'file_name',    'query.sql',
              'file_content', 'SELECT 1'))
) AS resp;

-- Status check works with http_request (GET, JSON response):
-- SELECT http_request(conn => 'darts_conn', method => 'GET', path => '/runs/<run_id>').text;
