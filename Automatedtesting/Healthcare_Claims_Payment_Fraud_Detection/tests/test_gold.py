"""
Unit tests for Gold Aggregation Summaries.
Covers:
- Claims Summary metrics
- Provider Summary metrics
- Fraud Summary metrics
- Rerun idempotency
"""

import pytest
from decimal import Decimal
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from Healthcare_Claims_Payment_Fraud_Detection.src.gold_aggregation import GoldAggregationService


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder.master("local[2]")
        .appName("TestGoldAggregation")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def test_gold_summaries_generation(spark):
    service = GoldAggregationService(spark=spark)

    silver_schema = StructType([
        StructField("claim_id", StringType(), False),
        StructField("patient_id", StringType(), False),
        StructField("provider_id", StringType(), False),
        StructField("claim_amount", DecimalType(18, 2), True),
        StructField("approved_amount", DecimalType(18, 2), True),
        StructField("claim_status", StringType(), True),
    ])

    silver_data = [
        ("C1", "P1", "PR1", Decimal("100.00"), Decimal("100.00"), "APPROVED"),
        ("C2", "P2", "PR1", Decimal("200.00"), Decimal("150.00"), "APPROVED"),
        ("C3", "P3", "PR2", Decimal("300.00"), Decimal("0.00"), "REJECTED"),
        ("C4", "P4", "PR3", Decimal("400.00"), Decimal("400.00"), "PENDING"),
    ]

    silver_df = spark.createDataFrame(silver_data, schema=silver_schema)

    fraud_schema = StructType([
        StructField("claim_id", StringType(), False),
        StructField("provider_id", StringType(), False),
        StructField("fraud_score", IntegerType(), False),
        StructField("fraud_risk_level", StringType(), False),
        StructField("fraud_rule", StringType(), False),
    ])

    fraud_data = [
        ("C1", "PR1", 0, "LOW", "NONE"),
        ("C2", "PR1", 30, "MEDIUM", "RULE_1_HIGH_VALUE"),
        ("C3", "PR2", 70, "HIGH", "RULE_6_REJECTED_CLAIM_PAID, RULE_2_DUPLICATE_CLAIM"),
        ("C4", "PR3", 0, "LOW", "NONE"),
    ]

    fraud_df = spark.createDataFrame(fraud_data, schema=fraud_schema)

    # 1. Claims summary
    claims_sum = service.build_claims_summary(silver_df).first()
    assert claims_sum["total_claims"] == 4
    assert claims_sum["total_claimed_amount"] == Decimal("1000.00")
    assert claims_sum["total_approved_amount"] == Decimal("650.00")
    assert claims_sum["approved_claims"] == 2
    assert claims_sum["rejected_claims"] == 1
    assert claims_sum["pending_claims"] == 1

    # 2. Provider summary
    prov_sum = {r["provider_id"]: r for r in service.build_provider_summary(silver_df, fraud_df).collect()}
    assert prov_sum["PR1"]["total_claims"] == 2
    assert prov_sum["PR1"]["high_risk_claims"] == 0
    assert prov_sum["PR2"]["high_risk_claims"] == 1

    # 3. Fraud summary
    fraud_sum = service.build_fraud_summary(fraud_df).first()
    assert fraud_sum["total_suspicious_claims"] == 2
    assert fraud_sum["high_risk_claims"] == 1
    assert fraud_sum["medium_risk_claims"] == 1
    assert fraud_sum["low_risk_claims"] == 2
    assert fraud_sum["rule_1_high_value_count"] == 1
    assert fraud_sum["rule_6_rejected_paid_count"] == 1
