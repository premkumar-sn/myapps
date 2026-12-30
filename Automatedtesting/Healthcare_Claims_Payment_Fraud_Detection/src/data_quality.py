"""
Data Quality Validation Module.
Runs comprehensive assertions across data layers and writes quality metrics
to Delta table: main.default.data_quality_audit.
"""

from datetime import datetime
from typing import Any, Dict, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from .audit_logging import StructuredLogger


class DataQualityAuditor:
    """Audits data quality rules and persists metrics to data_quality_audit table."""

    DQ_SCHEMA = StructType([
        StructField("batch_id", StringType(), False),
        StructField("layer_name", StringType(), False),
        StructField("total_records", LongType(), False),
        StructField("valid_records", LongType(), False),
        StructField("invalid_records", LongType(), False),
        StructField("duplicate_records", LongType(), False),
        StructField("execution_timestamp", TimestampType(), False),
    ])

    def __init__(
        self,
        spark: SparkSession,
        audit_table: str = "main.default.data_quality_audit",
    ):
        self.spark = spark
        self.audit_table = audit_table
        self.logger = StructuredLogger("DataQualityAuditor")

    def validate_bronze_layer(self, bronze_df: DataFrame, batch_id: str) -> Dict[str, Any]:
        """
        Validates Bronze layer data quality:
        - Mandatory columns presence and non-blank values
        - Invalid dates
        - Invalid numeric amounts
        - Retains invalid records, counts metrics
        """
        total = bronze_df.count()
        if total == 0:
            metrics = {
                "batch_id": batch_id,
                "layer_name": "BRONZE",
                "total_records": 0,
                "valid_records": 0,
                "invalid_records": 0,
                "duplicate_records": 0,
            }
            self._save_metrics(metrics)
            return metrics

        # Determine invalid records from bronze validation_status if already computed, else evaluate
        if "validation_status" in bronze_df.columns:
            valid_count = bronze_df.filter(F.col("validation_status") == "VALID").count()
            invalid_count = bronze_df.filter(F.col("validation_status") != "VALID").count()
        else:
            # Fallback evaluation
            date_regex = r"^\d{4}-\d{2}-\d{2}$"
            numeric_regex = r"^-?\d+(\.\d+)?$"
            is_valid = (
                F.col("claim_id").isNotNull() & (F.trim(F.col("claim_id")) != "") &
                F.col("patient_id").isNotNull() & (F.trim(F.col("patient_id")) != "") &
                F.col("provider_id").isNotNull() & (F.trim(F.col("provider_id")) != "") &
                F.col("claim_date").rlike(date_regex) &
                F.col("claim_amount").rlike(numeric_regex)
            )
            valid_count = bronze_df.filter(is_valid).count()
            invalid_count = total - valid_count

        # Compute duplicates based on claim_id
        distinct_claims = bronze_df.select("claim_id").filter(F.col("claim_id").isNotNull()).distinct().count()
        total_claims_with_id = bronze_df.filter(F.col("claim_id").isNotNull()).count()
        duplicate_count = max(0, total_claims_with_id - distinct_claims)

        metrics = {
            "batch_id": batch_id,
            "layer_name": "BRONZE",
            "total_records": total,
            "valid_records": valid_count,
            "invalid_records": invalid_count,
            "duplicate_records": duplicate_count,
        }
        self._save_metrics(metrics)
        return metrics

    def validate_silver_layer(self, silver_df: DataFrame, batch_id: str) -> Dict[str, Any]:
        """
        Validates Silver layer data quality:
        - Mandatory field null checks
        - Negative claim amounts
        - Missing patient or provider IDs
        - Approved amount exceeding claim amount
        - Duplicate claim IDs
        """
        total = silver_df.count()
        if total == 0:
            metrics = {
                "batch_id": batch_id,
                "layer_name": "SILVER",
                "total_records": 0,
                "valid_records": 0,
                "invalid_records": 0,
                "duplicate_records": 0,
            }
            self._save_metrics(metrics)
            return metrics

        # Rule checks
        is_invalid = (
            F.col("claim_id").isNull() | (F.trim(F.col("claim_id")) == "") |
            F.col("patient_id").isNull() | (F.trim(F.col("patient_id")) == "") |
            F.col("provider_id").isNull() | (F.trim(F.col("provider_id")) == "") |
            F.col("claim_date").isNull() |
            F.col("claim_amount").isNull() |
            (F.col("claim_amount") < 0) |
            (F.col("approved_amount").isNotNull() & (F.col("approved_amount") > F.col("claim_amount")))
        )

        invalid_count = silver_df.filter(is_invalid).count()
        valid_count = total - invalid_count

        distinct_claims = silver_df.select("claim_id").distinct().count()
        duplicate_count = max(0, total - distinct_claims)

        metrics = {
            "batch_id": batch_id,
            "layer_name": "SILVER",
            "total_records": total,
            "valid_records": valid_count,
            "invalid_records": invalid_count,
            "duplicate_records": duplicate_count,
        }
        self._save_metrics(metrics)
        return metrics

    def _save_metrics(self, metrics: Dict[str, Any]) -> None:
        """Persists data quality metrics row to Delta table."""
        try:
            row_data = [(
                metrics["batch_id"],
                metrics["layer_name"],
                int(metrics["total_records"]),
                int(metrics["valid_records"]),
                int(metrics["invalid_records"]),
                int(metrics["duplicate_records"]),
                datetime.utcnow(),
            )]
            df = self.spark.createDataFrame(row_data, schema=self.DQ_SCHEMA)
            df.write.format("delta").mode("append").saveAsTable(self.audit_table)
            self.logger.info("Saved data quality metrics", **metrics)
        except Exception as ex:
            self.logger.warning("Could not persist data quality audit metrics", error=str(ex))
