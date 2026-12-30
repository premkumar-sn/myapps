"""
Unit tests for Gold Fraud Detection Module.
Covers:
- Rule 1: High-value claim > 50,000 (weight 25)
- Rule 2: Duplicate claim IDs (weight 30)
- Rule 3: Approved amount > claim amount (weight 25)
- Rule 4: Multiple claims same patient and provider same date (weight 20)
- Rule 5: Rolling 30-day frequency > 5 claims for same patient (weight 30)
- Rule 6: Rejected claims marked paid (weight 20)
- Score cap at 100
- Risk classification (LOW, MEDIUM, HIGH)
"""

import pytest
from decimal import Decimal
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DecimalType,
    StringType,
    StructField,
    StructType,
)

from Healthcare_Claims_Payment_Fraud_Detection.src.fraud_detection import FraudDetectionService


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder.master("local[2]")
        .appName("TestFraudDetection")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def test_fraud_rules_scoring_and_caps(spark):
    service = FraudDetectionService(spark=spark)

    schema = StructType([
        StructField("claim_id", StringType(), False),
        StructField("patient_id", StringType(), False),
        StructField("provider_id", StringType(), False),
        StructField("claim_date", StringType(), True),
        StructField("claim_amount", DecimalType(18, 2), True),
        StructField("approved_amount", DecimalType(18, 2), True),
        StructField("claim_status", StringType(), True),
        StructField("payment_status", StringType(), True),
    ])

    test_claims = [
        # Normal low risk claim: score 0 -> LOW
        ("C1", "PT1", "PR1", "2026-01-01", Decimal("100.00"), Decimal("100.00"), "APPROVED", "PAID"),
        # Rule 1: High value (>50k): score 25 -> LOW
        ("C2", "PT2", "PR2", "2026-01-02", Decimal("60000.00"), Decimal("50000.00"), "APPROVED", "PAID"),
        # Rule 3 + Rule 1: Over-approved (25) + High value (25) = 50 -> MEDIUM
        ("C3", "PT3", "PR3", "2026-01-03", Decimal("55000.00"), Decimal("60000.00"), "APPROVED", "PAID"),
        # Rule 4: Multiple claims same patient and provider same date (PT4, PR4, 2026-01-04) -> 20
        ("C4A", "PT4", "PR4", "2026-01-04", Decimal("200.00"), Decimal("200.00"), "APPROVED", "PAID"),
        ("C4B", "PT4", "PR4", "2026-01-04", Decimal("300.00"), Decimal("300.00"), "APPROVED", "PAID"),
        # Rule 6: Rejected claim marked paid -> 20
        ("C6", "PT6", "PR6", "2026-01-05", Decimal("500.00"), Decimal("0.00"), "REJECTED", "PAID"),
        # High frequency patient (6 claims within 10 days) -> Rule 5 triggered (30)
        ("CF1", "PT-FREQ", "PRF", "2026-01-01", Decimal("100.00"), Decimal("100.00"), "APPROVED", "PAID"),
        ("CF2", "PT-FREQ", "PRF", "2026-01-02", Decimal("100.00"), Decimal("100.00"), "APPROVED", "PAID"),
        ("CF3", "PT-FREQ", "PRF", "2026-01-03", Decimal("100.00"), Decimal("100.00"), "APPROVED", "PAID"),
        ("CF4", "PT-FREQ", "PRF", "2026-01-04", Decimal("100.00"), Decimal("100.00"), "APPROVED", "PAID"),
        ("CF5", "PT-FREQ", "PRF", "2026-01-05", Decimal("100.00"), Decimal("100.00"), "APPROVED", "PAID"),
        ("CF6", "PT-FREQ", "PRF", "2026-01-06", Decimal("100.00"), Decimal("100.00"), "APPROVED", "PAID"),
        # Multi-rule trigger that would sum to >100: cap test
        # High value (25) + Over-approved (25) + Rejected paid (20) + Duplicate (30) + Same day (20) = 120 -> capped at 100 -> HIGH
        ("C-CAP", "PT-CAP", "PR-CAP", "2026-01-07", Decimal("75000.00"), Decimal("80000.00"), "REJECTED", "PAID"),
        ("C-CAP-2", "PT-CAP", "PR-CAP", "2026-01-07", Decimal("100.00"), Decimal("100.00"), "APPROVED", "PAID"),
    ]

    silver_df = spark.createDataFrame(test_claims, schema=schema)

    # Duplicates mock
    dup_schema = StructType([StructField("claim_id", StringType(), False)])
    duplicates_df = spark.createDataFrame([("C-CAP",)], schema=dup_schema)

    fraud_df = service.detect_fraud(silver_df, duplicates_df=duplicates_df)
    results = {r["claim_id"]: r for r in fraud_df.collect()}

    # C1 normal -> score 0, LOW
    assert results["C1"]["fraud_score"] == 0
    assert results["C1"]["fraud_risk_level"] == "LOW"

    # C2 high value -> score 25, LOW
    assert results["C2"]["fraud_score"] == 25
    assert results["C2"]["fraud_risk_level"] == "LOW"
    assert "RULE_1_HIGH_VALUE" in results["C2"]["fraud_rule"]

    # C3 high value + over approved -> 50, MEDIUM
    assert results["C3"]["fraud_score"] == 50
    assert results["C3"]["fraud_risk_level"] == "MEDIUM"

    # C4A, C4B same day -> 20
    assert results["C4A"]["fraud_score"] >= 20
    assert "RULE_4_SAME_PATIENT_PROVIDER_SAME_DAY" in results["C4A"]["fraud_rule"]

    # CF6 frequency exceeded in 30 days -> Rule 5 triggered
    assert "RULE_5_FREQUENCY_EXCEEDED_30D" in results["CF6"]["fraud_rule"]

    # C-CAP capped at 100
    assert results["C-CAP"]["fraud_score"] == 100
    assert results["C-CAP"]["fraud_risk_level"] == "HIGH"
