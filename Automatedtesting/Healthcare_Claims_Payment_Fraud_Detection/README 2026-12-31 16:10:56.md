# Healthcare Claims Payment Reconciliation and Fraud Detection

An end-to-end, production-grade Azure Databricks PySpark Data Engineering project built on Delta Lake, Unity Catalog, and Databricks Asset Bundles (DAB).

---

## 1. Project Overview & Architecture

This solution processes hospital and healthcare provider claims across a Delta Lake Medallion architecture:
- **Bronze Layer (`main.default.bronze_healthcare_claims`)**:
  - Ingests raw CSV claims preserving string representations and original statuses (no status allowlist restrictions).
  - Appends audit metadata (`ingestion_timestamp`, `source_file_name`, `batch_id`, SHA-256 `record_hash`).
  - Flags invalid records (`validation_status = 'INVALID'`) while retaining all data.
  - Implements file replay prevention tracked in `main.default.bronze_ingestion_audit`.
- **Silver Layer (`main.default.silver_healthcare_claims`)**:
  - Filters valid records, cleanses and trims whitespace, standardizes status to uppercase.
  - Typecasts dates (`DateType`) and amounts (`DecimalType(18,2)`).
  - Isolates duplicate claims deterministically into `main.default.silver_duplicate_claims`.
  - Quarantines unparseable rows into `main.default.silver_quarantine_claims`.
  - Idempotently upserts cleansed records using Delta `MERGE INTO` on `claim_id`.
- **Gold Payment Reconciliation (`main.default.gold_payment_reconciliation`)**:
  - Reconciles claims against payments with prioritized rules: `STATUS_MISMATCH`, `OVER_APPROVED`, `PARTIALLY_PAID`, `UNPAID`, `REVIEW_REQUIRED`, `MATCHED`, and `NOT_EVALUABLE` (when payment info is missing).
- **Gold Fraud Detection (`main.default.gold_fraud_detection`)**:
  - Evaluates 6 deterministic rules (High Value >$50k, Duplicates, Over-Approved, Same Patient/Provider Same Date, Rolling 30-Day Frequency >5 claims, Rejected Claim Paid).
  - Weights are scored, capped at 100, and classified into `LOW` (0-29), `MEDIUM` (30-59), and `HIGH` (60-100).
- **Gold Business Summaries**:
  - `gold_claims_summary`: Overall claim amounts and status counts.
  - `gold_provider_summary`: Provider claim metrics and high-risk claim volume.
  - `gold_fraud_summary`: Suspicious claim counts, risk distributions, and rule frequencies.
- **Auditing & Governance**:
  - `pipeline_execution_audit`: End-to-end run status, durations, and exception logs.
  - `data_quality_audit`: Validation metrics across layers.

---

## 2. Directory Structure

```text
Healthcare_Claims_Payment_Fraud_Detection/
├── databricks.yml
├── resources/
│   └── healthcare_workflow.yml
├── config/
│   └── config.yaml
├── src/
│   ├── __init__.py
│   ├── audit_logging.py
│   ├── bronze_ingestion.py
│   ├── data_quality.py
│   ├── fraud_detection.py
│   ├── gold_aggregation.py
│   ├── main.py
│   ├── payment_reconciliation.py
│   └── silver_transformation.py
├── tests/
│   ├── __init__.py
│   ├── test_bronze.py
│   ├── test_fraud_detection.py
│   ├── test_gold.py
│   ├── test_payment_reconciliation.py
│   └── test_silver.py
├── sample_data/
│   └── healthcare_claims.csv
├── scripts/
│   ├── setup_catalog.sql
│   └── validate_results.sql
├── requirements.txt
└── README.md
```

---

## 3. Step-by-Step Deployment Instructions

### Step 1: Project Prerequisites
- Azure Databricks workspace with Unity Catalog enabled.
- Python 3.10+ installed locally.
- Databricks CLI v0.205+ installed.
- Git installed.

### Step 2: Required Databricks Permissions
The deploying user or service principal requires:
- `USE CATALOG` and `CREATE SCHEMA` on catalog `main`.
- `USE SCHEMA`, `CREATE TABLE`, `CREATE VOLUME`, and `READ/WRITE VOLUME` on schema `main.default`.
- Cluster creation or `CAN USE` permission on an existing compute cluster.

### Step 3: Unity Catalog Configuration
Run `scripts/setup_catalog.sql` in the Databricks SQL Editor or Notebook:
```sql
CREATE CATALOG IF NOT EXISTS main;
CREATE SCHEMA IF NOT EXISTS main.default;
CREATE VOLUME IF NOT EXISTS main.default.healthcare_claims;
```

### Step 4: Volume Creation & Sample CSV Upload
Upload the synthetic dataset `sample_data/healthcare_claims.csv` to the Unity Catalog volume:
```bash
databricks fs cp sample_data/healthcare_claims.csv dbfs:/Volumes/main/default/healthcare_claims/input/healthcare_claims.csv
```

### Step 5: Databricks CLI Authentication
Authenticate with your workspace:
```bash
databricks auth login --host https://<databricks-instance-url>
```
Or set environment variables:
```bash
export DATABRICKS_HOST="https://<databricks-instance-url>"
export DATABRICKS_TOKEN="dapi..."
```

### Step 6: Bundle Validation
Validate the Databricks Asset Bundle structure:
```bash
databricks bundle validate
```

### Step 7: Bundle Deployment
Deploy the bundle to your target environment (`dev` or `prod`):
```bash
databricks bundle deploy -t dev
```

### Step 8: Job Execution
Run the deployed pipeline:
```bash
databricks bundle run healthcare_claims_pipeline
```

### Step 9: Output Verification
Execute the queries in `scripts/validate_results.sql` to verify Delta tables:
```sql
SELECT * FROM main.default.gold_claims_summary;
SELECT * FROM main.default.gold_fraud_summary;
SELECT * FROM main.default.data_quality_audit;
```

### Step 10: Troubleshooting
- **File Not Ingested**: Check if `main.default.bronze_ingestion_audit` already marked the file as `SUCCESS`. To force re-ingestion, pass `--file-path` with a new batch ID or remove the audit row.
- **Compute Cluster Errors**: Ensure `var.cluster_id` in `databricks.yml` matches your workspace cluster ID.
- **Permission Denied on Volume**: Verify UC storage credential has blob storage read permissions.

### Step 11: Cleanup Instructions
To tear down the deployed bundle and resources:
```bash
databricks bundle destroy
```
To drop the created Delta tables and volume:
```sql
DROP VOLUME IF EXISTS main.default.healthcare_claims;
DROP TABLE IF EXISTS main.default.bronze_healthcare_claims;
DROP TABLE IF EXISTS main.default.bronze_ingestion_audit;
DROP TABLE IF EXISTS main.default.silver_healthcare_claims;
DROP TABLE IF EXISTS main.default.silver_duplicate_claims;
DROP TABLE IF EXISTS main.default.silver_quarantine_claims;
DROP TABLE IF EXISTS main.default.gold_payment_reconciliation;
DROP TABLE IF EXISTS main.default.gold_fraud_detection;
DROP TABLE IF EXISTS main.default.gold_claims_summary;
DROP TABLE IF EXISTS main.default.gold_provider_summary;
DROP TABLE IF EXISTS main.default.gold_fraud_summary;
DROP TABLE IF EXISTS main.default.data_quality_audit;
DROP TABLE IF EXISTS main.default.pipeline_execution_audit;
```
