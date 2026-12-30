"""
Unit tests for Gold Payment Reconciliation.
Covers:
- Prioritized reconciliation status:
  * STATUS_MISMATCH (rejected claims paid)
  * OVER_APPROVED (approved > claimed)
  * PARTIALLY_PAID
  * UNPAID (approved claims without payment)
  * REVIEW_REQUIRED (payment date < claim date)
  * MATCHED
  * NOT_EVALUABLE (missing payment info)
- Approved amount != paid amount handling
"""

import pytest
from decimal import Decimal
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DateType,
    DecimalType,
    StringType,
    StructField,
    StructType,
)

from Healthcare_Claims_Payment_Fraud_Detection.src.payment_reconciliation import PaymentReconciliationService


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder.master("local[2]")
        .appName("TestPaymentReconciliation")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def test_reconciliation_rules(spark):
    service = PaymentReconciliationService(spark=spark)

    schema = StructType([
        StructField("claim_id", StringType(), False),
        StructField("patient_id", StringType(), False),
        StructField("provider_id", StringType(), False),
        StructField("claim_date", StringType(), True),
        StructField("claim_amount", DecimalType(18, 2), True),
        StructField("approved_amount", DecimalType(18, 2), True),
        StructField("claim_status", StringType(), True),
        StructField("payment_status", StringType(), True),
        StructField("payment_date", StringType(), True),
        StructField("paid_amount", DecimalType(18, 2), True),
        StructField("payment_reference", StringType(), True),
    ])

    test_rows = [
        # 1. Matched
        ("CLM-1", "PT-1", "PR-1", "2026-01-05", Decimal("200.00"), Decimal("200.00"), "APPROVED", "PAID", "2026-01-10", Decimal("200.00"), "REF1"),
        # 2. Status mismatch (Rejected claim marked paid)
        ("CLM-2", "PT-2", "PR-2", "2026-01-06", Decimal("300.00"), Decimal("0.00"), "REJECTED", "PAID", "2026-01-12", Decimal("300.00"), "REF2"),
        # 3. Over approved (approved > claimed)
        ("CLM-3", "PT-3", "PR-3", "2026-01-07", Decimal("400.00"), Decimal("500.00"), "APPROVED", "PAID", "2026-01-15", Decimal("500.00"), "REF3"),
        # 4. Partially paid
        ("CLM-4", "PT-4", "PR-4", "2026-01-08", Decimal("500.00"), Decimal("500.00"), "APPROVED", "PARTIALLY_PAID", "2026-01-16", Decimal("300.00"), "REF4"),
        # 5. Unpaid approved claim
        ("CLM-5", "PT-5", "PR-5", "2026-01-09", Decimal("600.00"), Decimal("600.00"), "APPROVED", "UNPAID", None, Decimal("0.00"), None),
        # 6. Payment date earlier than claim date -> REVIEW_REQUIRED
        ("CLM-6", "PT-6", "PR-6", "2026-01-20", Decimal("150.00"), Decimal("150.00"), "APPROVED", "PAID", "2026-01-10", Decimal("150.00"), "REF6"),
        # 7. Not evaluable (payment fields null)
        ("CLM-7", "PT-7", "PR-7", "2026-01-21", Decimal("250.00"), Decimal("250.00"), "PENDING", None, None, None, None),
    ]

    silver_df = spark.createDataFrame(test_rows, schema=schema)
    reconciled_df = service.reconcile(silver_df)
    results = {r["claim_id"]: r["reconciliation_status"] for r in reconciled_df.collect()}

    assert results["CLM-1"] == "MATCHED"
    assert results["CLM-2"] == "STATUS_MISMATCH"
    assert results["CLM-3"] == "OVER_APPROVED"
    assert results["CLM-4"] == "PARTIALLY_PAID"
    assert results["CLM-5"] == "UNPAID"
    assert results["CLM-6"] == "REVIEW_REQUIRED"
    assert results["CLM-7"] == "NOT_EVALUABLE"
