"""
End-to-End Healthcare Claims Pipeline Entry Point.
Supports running individual stages or the entire pipeline via CLI / Databricks Job parameters.
Steps:
- bronze: Ingests raw CSV claims into Bronze Delta table
- silver: Cleanses and transforms claims into Silver Delta table with MERGE
- reconcile: Reconciles payments and writes to Gold reconciliation Delta table
- fraud: Computes fraud indicators and scores into Gold fraud Delta table
- gold: Generates Gold summary reporting tables
- dq: Audits data quality across layers
- all: Runs the complete end-to-end pipeline in order
"""

import argparse
import os
import sys
from datetime import datetime
from typing import Optional

import yaml
from pyspark.sql import SparkSession

from .audit_logging import PipelineAuditLogger, StructuredLogger
from .bronze_ingestion import BronzeIngestionService
from .data_quality import DataQualityAuditor
from .fraud_detection import FraudDetectionService
from .gold_aggregation import GoldAggregationService
from .payment_reconciliation import PaymentReconciliationService
from .silver_transformation import SilverTransformationService


def get_spark_session() -> SparkSession:
    """Builds or fetches active SparkSession configured with Delta Lake."""
    builder = (
        SparkSession.builder.appName("HealthcareClaimsPaymentFraudDetection")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )
    return builder.getOrCreate()


def load_config(config_path: Optional[str] = None) -> dict:
    """Loads YAML pipeline configuration."""
    if not config_path:
        base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        config_path = os.path.join(base_dir, "config", "config.yaml")

    if os.path.exists(config_path):
        with open(config_path, "r", encoding="utf-8") as f:
            return yaml.safe_load(f)
    return {}


def run_pipeline(step: str = "all", config_path: Optional[str] = None, batch_id: Optional[str] = None, file_path: Optional[str] = None) -> int:
    """Orchestrates end-to-end pipeline execution with structured audit logging."""
    spark = get_spark_session()
    config = load_config(config_path)
    tables = config.get("tables", {})
    volume = config.get("volume", {})

    audit_logger = PipelineAuditLogger(
        spark=spark,
        table_name=tables.get("pipeline_audit", "main.default.pipeline_execution_audit"),
        pipeline_name="healthcare_claims_pipeline",
    )
    run_id = audit_logger.start_pipeline()
    logger = StructuredLogger("MainRunner")
    records_processed = 0

    try:
        logger.info("Executing pipeline step", step=step, run_id=run_id)

        # 1. Bronze Ingestion
        if step in ("bronze", "all"):
            bronze_svc = BronzeIngestionService(
                spark=spark,
                bronze_table=tables.get("bronze_claims", "main.default.bronze_healthcare_claims"),
                audit_table=tables.get("bronze_audit", "main.default.bronze_ingestion_audit"),
                volume_path=volume.get("base_path", "/Volumes/main/default/healthcare_claims/input/"),
            )
            df_bronze = bronze_svc.ingest_csv(file_path=file_path, batch_id=batch_id)
            if df_bronze:
                records_processed = df_bronze.count()

        # 2. Silver Transformation
        if step in ("silver", "all"):
            silver_svc = SilverTransformationService(
                spark=spark,
                bronze_table=tables.get("bronze_claims", "main.default.bronze_healthcare_claims"),
                silver_table=tables.get("silver_claims", "main.default.silver_healthcare_claims"),
                duplicate_table=tables.get("silver_duplicates", "main.default.silver_duplicate_claims"),
                quarantine_table=tables.get("silver_quarantine", "main.default.silver_quarantine_claims"),
            )
            df_silver = silver_svc.process_silver(batch_id=batch_id)
            records_processed = df_silver.count()

        # 3. Gold Payment Reconciliation
        if step in ("reconcile", "all"):
            recon_svc = PaymentReconciliationService(
                spark=spark,
                silver_table=tables.get("silver_claims", "main.default.silver_healthcare_claims"),
                reconciliation_table=tables.get("gold_reconciliation", "main.default.gold_payment_reconciliation"),
            )
            recon_svc.process()

        # 4. Gold Fraud Detection
        if step in ("fraud", "all"):
            fraud_svc = FraudDetectionService(
                spark=spark,
                silver_table=tables.get("silver_claims", "main.default.silver_healthcare_claims"),
                duplicate_table=tables.get("silver_duplicates", "main.default.silver_duplicate_claims"),
                fraud_table=tables.get("gold_fraud", "main.default.gold_fraud_detection"),
            )
            fraud_svc.process()

        # 5. Gold Reporting Aggregations
        if step in ("gold", "all"):
            agg_svc = GoldAggregationService(
                spark=spark,
                silver_table=tables.get("silver_claims", "main.default.silver_healthcare_claims"),
                fraud_table=tables.get("gold_fraud", "main.default.gold_fraud_detection"),
                claims_summary_table=tables.get("gold_claims_summary", "main.default.gold_claims_summary"),
                provider_summary_table=tables.get("gold_provider_summary", "main.default.gold_provider_summary"),
                fraud_summary_table=tables.get("gold_fraud_summary", "main.default.gold_fraud_summary"),
            )
            agg_svc.process()

        # 6. Data Quality Validation
        if step in ("dq", "all"):
            dq_auditor = DataQualityAuditor(
                spark=spark,
                audit_table=tables.get("dq_audit", "main.default.data_quality_audit"),
            )
            if spark.catalog.tableExists(tables.get("silver_claims", "main.default.silver_healthcare_claims")):
                silver_df = spark.table(tables.get("silver_claims", "main.default.silver_healthcare_claims"))
                dq_auditor.validate_silver_layer(silver_df, batch_id or "adhoc_dq")

        audit_logger.complete_pipeline(records_processed=records_processed)
        logger.info("Pipeline step completed successfully", step=step, run_id=run_id)
        return 0

    except Exception as ex:
        audit_logger.fail_pipeline(error=ex, records_processed=records_processed)
        logger.error("Pipeline step failed with exception", step=step, error=str(ex))
        return 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Healthcare Claims Ingestion & Fraud Detection Pipeline")
    parser.add_argument(
        "--step",
        choices=["bronze", "silver", "reconcile", "fraud", "gold", "dq", "all"],
        default="all",
        help="Pipeline step to execute",
    )
    parser.add_argument("--config", default=None, help="Path to config.yaml")
    parser.add_argument("--batch-id", default=None, help="Batch ID identifier")
    parser.add_argument("--file-path", default=None, help="Custom CSV input file path")

    args = parser.parse_args()
    exit_code = run_pipeline(
        step=args.step,
        config_path=args.config,
        batch_id=args.batch_id,
        file_path=args.file_path,
    )
    sys.exit(exit_code)
