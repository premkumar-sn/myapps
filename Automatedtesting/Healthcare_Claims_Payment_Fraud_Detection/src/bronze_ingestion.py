"""
Bronze Layer Claims Ingestion.
Reads raw healthcare claims CSV files from a configurable Unity Catalog volume,
preserves raw string representations, generates metadata (ingestion timestamp,
source file name, batch ID, SHA-256 record hash), validates mandatory fields,
retains invalid records without status allowlist filtering or deduplication,
prevents file-level re-ingestion via bronze_ingestion_audit, and writes to
Delta table: main.default.bronze_healthcare_claims.
"""

import os
import uuid
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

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
from .data_quality import DataQualityAuditor


class BronzeIngestionService:
    """Ingests raw CSV claims into Unity Catalog Bronze Delta Lake."""

    AUDIT_SCHEMA = StructType([
        StructField("file_name", StringType(), False),
        StructField("batch_id", StringType(), False),
        StructField("status", StringType(), False),
        StructField("total_records", LongType(), False),
        StructField("valid_records", LongType(), False),
        StructField("invalid_records", LongType(), False),
        StructField("ingestion_timestamp", TimestampType(), False),
    ])

    # Raw expected columns from CSV (all stored as strings in Bronze)
    SOURCE_COLUMNS = [
        "claim_id",
        "patient_id",
        "provider_id",
        "claim_date",
        "diagnosis_code",
        "procedure_code",
        "claim_amount",
        "approved_amount",
        "claim_status",
        "payment_status",
        "payment_date",
        "paid_amount",
        "payment_reference",
    ]

    def __init__(
        self,
        spark: SparkSession,
        bronze_table: str = "main.default.bronze_healthcare_claims",
        audit_table: str = "main.default.bronze_ingestion_audit",
        volume_path: str = "/Volumes/main/default/healthcare_claims/input/",
    ):
        self.spark = spark
        self.bronze_table = bronze_table
        self.audit_table = audit_table
        self.volume_path = volume_path
        self.logger = StructuredLogger("BronzeIngestionService")
        self.dq_auditor = DataQualityAuditor(spark)

    def is_file_already_ingested(self, file_name: str) -> bool:
        """Checks bronze_ingestion_audit to prevent file-level replay."""
        try:
            if not self.spark.catalog.tableExists(self.audit_table):
                return False
            audit_df = self.spark.table(self.audit_table)
            count = audit_df.filter(
                (F.col("file_name") == file_name) & (F.col("status") == "SUCCESS")
            ).count()
            return count > 0
        except Exception as ex:
            self.logger.warning("Could not check ingestion audit table; assuming not ingested", error=str(ex))
            return False

    def record_ingestion_audit(
        self,
        file_name: str,
        batch_id: str,
        status: str,
        total_records: int,
        valid_records: int,
        invalid_records: int,
    ) -> None:
        """Records file ingestion audit outcome for replay prevention."""
        try:
            row_data = [(
                file_name,
                batch_id,
                status,
                int(total_records),
                int(valid_records),
                int(invalid_records),
                datetime.utcnow(),
            )]
            df = self.spark.createDataFrame(row_data, schema=self.AUDIT_SCHEMA)
            df.write.format("delta").mode("append").saveAsTable(self.audit_table)
        except Exception as ex:
            self.logger.warning("Could not record file ingestion audit", error=str(ex))

    def validate_and_enrich_bronze(
        self,
        raw_df: DataFrame,
        source_file_name: str,
        batch_id: str,
    ) -> DataFrame:
        """
        Validates raw claims and adds metadata:
        - Ingestion metadata: ingestion_timestamp, source_file_name, batch_id, record_hash
        - Mandatory columns presence: claim_id, patient_id, provider_id, claim_date, claim_amount
        - Claim date format: yyyy-MM-dd
        - Numeric validation: claim_amount, approved_amount
        - Retains invalid records with validation_status and validation_error_message
        - NO status allowlist enforcement (all statuses allowed)
        - NO claim-level deduplication (retained in Bronze)
        """
        # Ensure all expected source columns exist as strings
        df = raw_df
        for col in self.SOURCE_COLUMNS:
            if col not in df.columns:
                df = df.withColumn(col, F.lit(None).cast(StringType()))
            else:
                df = df.withColumn(col, F.col(col).cast(StringType()))

        # Add ingestion metadata
        df = (
            df.withColumn("ingestion_timestamp", F.current_timestamp())
            .withColumn("source_file_name", F.lit(source_file_name))
            .withColumn("batch_id", F.lit(batch_id))
        )

        # Compute SHA-256 hash across raw source fields
        hash_expr = F.sha2(
            F.concat_ws("||", *[F.coalesce(F.col(c), F.lit("")) for c in self.SOURCE_COLUMNS]),
            256,
        )
        df = df.withColumn("record_hash", hash_expr)

        # Build validation conditions
        date_pattern = r"^\d{4}-\d{2}-\d{2}$"
        numeric_pattern = r"^-?\d+(\.\d+)?$"

        cond_claim_id = F.col("claim_id").isNotNull() & (F.trim(F.col("claim_id")) != "")
        cond_patient_id = F.col("patient_id").isNotNull() & (F.trim(F.col("patient_id")) != "")
        cond_provider_id = F.col("provider_id").isNotNull() & (F.trim(F.col("provider_id")) != "")
        cond_claim_date = (
            F.col("claim_date").isNotNull() &
            (F.trim(F.col("claim_date")) != "") &
            F.col("claim_date").rlike(date_pattern)
        )
        cond_claim_amount = (
            F.col("claim_amount").isNotNull() &
            (F.trim(F.col("claim_amount")) != "") &
            F.col("claim_amount").rlike(numeric_pattern)
        )
        cond_approved_amount = (
            F.col("approved_amount").isNull() |
            (F.trim(F.col("approved_amount")) == "") |
            F.col("approved_amount").rlike(numeric_pattern)
        )

        # Compose error messages
        errors = []
        errors.append(F.when(~cond_claim_id, F.lit("Missing mandatory claim_id;")).otherwise(F.lit("")))
        errors.append(F.when(~cond_patient_id, F.lit("Missing mandatory patient_id;")).otherwise(F.lit("")))
        errors.append(F.when(~cond_provider_id, F.lit("Missing mandatory provider_id;")).otherwise(F.lit("")))
        errors.append(F.when(~cond_claim_date, F.lit("Invalid or missing claim_date (expected yyyy-MM-dd);")).otherwise(F.lit("")))
        errors.append(F.when(~cond_claim_amount, F.lit("Invalid or missing numeric claim_amount;")).otherwise(F.lit("")))
        errors.append(F.when(~cond_approved_amount, F.lit("Invalid numeric approved_amount;")).otherwise(F.lit("")))

        combined_error_expr = F.concat(*errors)

        is_valid_expr = (
            cond_claim_id &
            cond_patient_id &
            cond_provider_id &
            cond_claim_date &
            cond_claim_amount &
            cond_approved_amount
        )

        df = df.withColumn(
            "validation_status",
            F.when(is_valid_expr, F.lit("VALID")).otherwise(F.lit("INVALID")),
        ).withColumn(
            "validation_error_message",
            F.when(is_valid_expr, F.lit(None).cast(StringType())).otherwise(
                F.regexp_replace(combined_error_expr, ";$", "")
            ),
        )

        return df

    def ingest_csv(
        self,
        file_path: Optional[str] = None,
        batch_id: Optional[str] = None,
        force_replay: bool = False,
    ) -> Optional[DataFrame]:
        """
        Ingests CSV file from path or volume into Bronze Delta table.
        Prevents replay unless force_replay is True.
        """
        source_path = file_path or self.volume_path
        batch = batch_id or f"batch_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
        file_name = os.path.basename(source_path)

        self.logger.info("Starting Bronze ingestion", path=source_path, batch_id=batch)

        if not force_replay and self.is_file_already_ingested(file_name):
            self.logger.warning(
                "File already successfully ingested; skipping replay",
                file_name=file_name,
            )
            return None

        # Read CSV with PySpark - all as strings
        raw_df = (
            self.spark.read.format("csv")
            .option("header", "true")
            .option("inferSchema", "false")
            .option("delimiter", ",")
            .option("quote", '"')
            .option("multiLine", "false")
            .load(source_path)
        )

        enriched_df = self.validate_and_enrich_bronze(raw_df, file_name, batch)

        # Write to Delta Bronze table
        enriched_df.write.format("delta").mode("append").saveAsTable(self.bronze_table)

        # Compute summary metrics for audit
        total_records = enriched_df.count()
        valid_records = enriched_df.filter(F.col("validation_status") == "VALID").count()
        invalid_records = total_records - valid_records

        # Record ingestion audit
        self.record_ingestion_audit(
            file_name=file_name,
            batch_id=batch,
            status="SUCCESS",
            total_records=total_records,
            valid_records=valid_records,
            invalid_records=invalid_records,
        )

        # Record data quality audit
        self.dq_auditor.validate_bronze_layer(enriched_df, batch)

        self.logger.info(
            "Bronze ingestion completed",
            batch_id=batch,
            total_records=total_records,
            valid_records=valid_records,
            invalid_records=invalid_records,
        )
        return enriched_df
