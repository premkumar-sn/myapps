-- validate_results.sql
-- Validation queries for all Healthcare Claims Delta tables in Unity Catalog

-- 1. Check Bronze Ingestion row count and status distribution
SELECT validation_status, count(*) AS claim_count
FROM main.default.bronze_healthcare_claims
GROUP BY validation_status;

-- 2. Check Bronze Ingestion Audit
SELECT file_name, batch_id, status, total_records, valid_records, invalid_records, ingestion_timestamp
FROM main.default.bronze_ingestion_audit
ORDER BY ingestion_timestamp DESC;

-- 3. Check Silver Transformed Claims count and deduplication integrity
SELECT count(*) AS total_silver_claims, count(DISTINCT claim_id) AS distinct_claim_ids
FROM main.default.silver_healthcare_claims;

-- 4. Check Silver Duplicates Delta table
SELECT claim_id, count(*) AS duplicate_instances
FROM main.default.silver_duplicate_claims
GROUP BY claim_id;

-- 5. Check Silver Quarantine records
SELECT quarantine_reason, count(*) AS quarantined_count
FROM main.default.silver_quarantine_claims
GROUP BY quarantine_reason;

-- 6. Check Gold Payment Reconciliation status distribution
SELECT reconciliation_status, count(*) AS record_count, sum(claim_amount) AS total_claimed, sum(approved_amount) AS total_approved
FROM main.default.gold_payment_reconciliation
GROUP BY reconciliation_status
ORDER BY record_count DESC;

-- 7. Check Gold Fraud Detection records and risk distribution
SELECT fraud_risk_level, count(*) AS suspicious_count, avg(fraud_score) AS avg_fraud_score
FROM main.default.gold_fraud_detection
GROUP BY fraud_risk_level;

-- 8. Check Gold Claims Summary
SELECT * FROM main.default.gold_claims_summary;

-- 9. Check Gold Provider Summary (top providers by claim volume)
SELECT provider_id, total_claims, total_claimed_amount, total_approved_amount, high_risk_claims
FROM main.default.gold_provider_summary
ORDER BY total_claims DESC
LIMIT 10;

-- 10. Check Gold Fraud Summary
SELECT * FROM main.default.gold_fraud_summary;

-- 11. Check Data Quality Audit Log
SELECT batch_id, layer_name, total_records, valid_records, invalid_records, duplicate_records, execution_timestamp
FROM main.default.data_quality_audit
ORDER BY execution_timestamp DESC;

-- 12. Check Pipeline Execution Audit Log
SELECT run_id, pipeline_name, start_time, end_time, execution_status, records_processed, error_message
FROM main.default.pipeline_execution_audit
ORDER BY start_time DESC;
