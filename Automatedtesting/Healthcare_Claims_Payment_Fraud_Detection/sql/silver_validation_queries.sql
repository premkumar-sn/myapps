-- Count records by claim_status in silver
SELECT claim_status, COUNT(*) as count
FROM main.default.darts_silver_claims
GROUP BY claim_status;

-- Check for null mandatory fields
SELECT COUNT(*) as null_count
FROM main.default.darts_silver_claims
WHERE claim_id IS NULL 
   OR patient_id IS NULL 
   OR claim_date IS NULL;

-- Quality score distribution
SELECT 
  CASE 
    WHEN quality_score >= 90 THEN 'Excellent (90-100)'
    WHEN quality_score >= 70 THEN 'Good (70-89)'
    WHEN quality_score >= 50 THEN 'Fair (50-69)'
    ELSE 'Poor (<50)'
  END as quality_tier,
  COUNT(*) as count
FROM main.default.darts_silver_claims
GROUP BY quality_tier;

-- Compare bronze vs silver record counts
SELECT 
  'Bronze' as layer, COUNT(*) as record_count 
FROM main.default.darts_bronze_claims
UNION ALL
SELECT 
  'Silver' as layer, COUNT(*) as record_count 
FROM main.default.darts_silver_claims;