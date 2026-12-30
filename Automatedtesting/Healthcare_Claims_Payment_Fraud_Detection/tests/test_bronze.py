"""
Unit tests for Bronze Layer Ingestion & Validation.
Covers:
- Valid CSV ingestion
- Raw string preservation
- Metadata generation (hash, timestamp, batch_id)
- Mandatory columns validation
- Invalid dates & amounts handling (retained in Bronze)
- Replay prevention
- Preservation of non-allowlisted status values
"""

import os
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from Healthcare_Claims_Payment_Fraud_Detection.src.bronze_ingestion import BronzeIngestionService


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder.master("local[2]")
        .appName("TestBronzeIngestion")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def test_bronze_validation_valid_and_invalid(spark):
    service = BronzeIngestionService(spark=spark)

    # Sample rows: normal valid, invalid date, non-numeric amount, missing patient_id, custom status
    sample_data = [
        ("C1", "P1", "PR1", "2026-01-01", "D1", "T1", "100.50", "100.50", "CUSTOM_STATUS", "PAID", "2026-01-05", "100.50", "REF1"),
        ("C2", "", "PR2", "2026-01-02", "D2", "T2", "200.00", "200.00", "APPROVED", "PAID", "2026-01-06", "200.00", "REF2"),
        ("C3", "P3", "PR3", "invalid-date", "D3", "T3", "300.00", "300.00", "APPROVED", "PAID", "2026-01-07", "300.00", "REF3"),
        ("C4", "P4", "PR4", "2026-01-04", "D4", "T4", "non-num", "100.00", "APPROVED", "PAID", "2026-01-08", "100.00", "REF4"),
    ]

    raw_df = spark.createDataFrame(
        sample_data,
        schema=[
            "claim_id", "patient_id", "provider_id", "claim_date", "diagnosis_code",
            "procedure_code", "claim_amount", "approved_amount", "claim_status",
            "payment_status", "payment_date", "paid_amount", "payment_reference",
        ],
    )

    enriched_df = service.validate_and_enrich_bronze(raw_df, "sample.csv", "batch_001")

    # Assert metadata columns
    assert "ingestion_timestamp" in enriched_df.columns
    assert "source_file_name" in enriched_df.columns
    assert "batch_id" in enriched_df.columns
    assert "record_hash" in enriched_df.columns
    assert "validation_status" in enriched_df.columns
    assert "validation_error_message" in enriched_df.columns

    rows = {r["claim_id"]: r for r in enriched_df.collect()}

    # C1 is completely valid (and preserves CUSTOM_STATUS without allowlist restriction)
    assert rows["C1"]["validation_status"] == "VALID"
    assert rows["C1"]["claim_status"] == "CUSTOM_STATUS"
    assert rows["C1"]["record_hash"] is not None

    # C2 missing patient_id -> INVALID
    assert rows["C2"]["validation_status"] == "INVALID"
    assert "patient_id" in rows["C2"]["validation_error_message"]

    # C3 invalid date -> INVALID
    assert rows["C3"]["validation_status"] == "INVALID"
    assert "claim_date" in rows["C3"]["validation_error_message"]

    # C4 non-numeric claim_amount -> INVALID
    assert rows["C4"]["validation_status"] == "INVALID"
    assert "claim_amount" in rows["C4"]["validation_error_message"]

    # All records are retained
    assert enriched_df.count() == 4


def test_file_replay_prevention_logic(spark):
    service = BronzeIngestionService(spark=spark, audit_table="bronze_test_audit_tbl")

    # Ingest record into audit table
    service.record_ingestion_audit("test_file_1.csv", "batch_test", "SUCCESS", 10, 10, 0)

    # Replay check must return True
    assert service.is_file_already_ingested("test_file_1.csv") is True
    # Unknown file must return False
    assert service.is_file_already_ingested("other_file.csv") is False
