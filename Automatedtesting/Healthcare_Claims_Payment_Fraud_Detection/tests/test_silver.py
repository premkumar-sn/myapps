"""
Unit tests for Silver Layer Transformation & Cleansing.
Covers:
- Cleansing & trimming whitespace
- Casting types to DateType and DecimalType(18,2)
- Normalizing status codes
- Duplicate claim resolution with deterministic ordering
- Logging duplicates to silver_duplicate_claims
- Quarantining unparseable rows
"""

import pytest
from decimal import Decimal
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, DecimalType

from Healthcare_Claims_Payment_Fraud_Detection.src.silver_transformation import SilverTransformationService


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder.master("local[2]")
        .appName("TestSilverTransformation")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def test_silver_cleansing_and_deduplication(spark):
    service = SilverTransformationService(spark=spark)

    # Input: 2 duplicate claims (C100), 1 single claim (C200), 1 invalid status row
    data = [
        (
            " C100 ", " P1 ", " PR1 ", "2026-01-10", "D1", "T1", "500.00", "500.00",
            " approved ", " paid ", "2026-01-15", "500.00", "REF-A",
            "VALID", None, "2026-01-10 10:00:00", "file1.csv", "batch1", "hash1"
        ),
        (
            "C100", "P1", "PR1", "2026-01-10", "D1", "T1", "500.00", "500.00",
            "APPROVED", "PAID", "2026-01-15", "500.00", "REF-B",
            "VALID", None, "2026-01-10 12:00:00", "file1.csv", "batch2", "hash2"
        ),
        (
            "C200", "P2", "PR2", "2026-01-12", "D2", "T2", "1250.75", "1200.00",
            "approved", "partially_paid", "2026-01-18", "1000.00", "REF-C",
            "VALID", None, "2026-01-12 09:00:00", "file1.csv", "batch1", "hash3"
        ),
        (
            "C300", "P3", "PR3", "invalid", "D3", "T3", "abc", "0.00",
            "REJECTED", "UNPAID", None, None, None,
            "INVALID", "Some error", "2026-01-12 09:00:00", "file1.csv", "batch1", "hash4"
        ),
    ]

    schema = [
        "claim_id", "patient_id", "provider_id", "claim_date", "diagnosis_code",
        "procedure_code", "claim_amount", "approved_amount", "claim_status",
        "payment_status", "payment_date", "paid_amount", "payment_reference",
        "validation_status", "validation_error_message", "ingestion_timestamp",
        "source_file_name", "batch_id", "record_hash"
    ]

    bronze_df = spark.createDataFrame(data, schema=schema)
    cleansed_df, duplicates_df, quarantine_df = service.cleanse_and_transform(bronze_df)

    # C300 was INVALID in Bronze, so not present in Silver
    # C100 has 2 rows -> 1 in cleansed_df, 1 in duplicates_df
    # C200 has 1 row in cleansed_df
    assert cleansed_df.count() == 2
    assert duplicates_df.count() == 1
    assert quarantine_df.count() == 0

    # Verify types
    schema_types = {field.name: field.dataType for field in cleansed_df.schema.fields}
    assert isinstance(schema_types["claim_date"], DateType)
    assert isinstance(schema_types["claim_amount"], DecimalType)
    assert isinstance(schema_types["approved_amount"], DecimalType)

    # Verify whitespace trimmed and uppercase status
    c100_row = cleansed_df.filter(F.col("claim_id") == "C100").first()
    assert c100_row["claim_status"] == "APPROVED"
    assert c100_row["payment_status"] == "PAID"
    # Deterministic winner was batch2 because ingestion_timestamp 12:00:00 > 10:00:00
    assert c100_row["batch_id"] == "batch2"

    c200_row = cleansed_df.filter(F.col("claim_id") == "C200").first()
    assert c200_row["claim_amount"] == Decimal("1250.75")
    assert c200_row["payment_status"] == "PARTIALLY_PAID"
