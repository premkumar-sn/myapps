"""
Deployable PySpark Databricks validation script.
Reads source and target datasets (Delta table, Parquet, or CSV),
runs comparison, checks schemas, and sends alert email when discrepancies occur.
Usable via Databricks spark-submit, dbutils widgets, or command line arguments.
"""

import sys
import argparse
import json
from typing import Dict, Any, List, Optional
from pyspark.sql import SparkSession

from src.spark_comparator import PySparkSourceTargetComparator
from src.alert_mailer import AlertMailer


def get_spark_session(app_name: str = "Databricks_Source_Target_Validation") -> SparkSession:
    """
    Get or create SparkSession. On Databricks, existing SparkSession is automatically reused.
    """
    return SparkSession.builder.appName(app_name).getOrCreate()


def get_job_parameters() -> Dict[str, Any]:
    """
    Retrieve parameters from Databricks dbutils widgets if present,
    otherwise parse command line arguments.
    """
    params: Dict[str, Any] = {}

    # Check for Databricks dbutils in global/builtins namespace
    try:
        import IPython
        dbutils = IPython.get_ipython().user_ns.get("dbutils")
    except Exception:
        dbutils = None

    if dbutils is None:
        try:
            # Databricks runtime alternative
            from pyspark.dbutils import DBUtils
            spark = get_spark_session()
            dbutils = DBUtils(spark)
        except Exception:
            dbutils = None

    if dbutils is not None:
        try:
            params["source_path"] = dbutils.widgets.get("source_path")
            params["target_path"] = dbutils.widgets.get("target_path")
            params["key_columns"] = [k.strip() for k in dbutils.widgets.get("key_columns").split(",")]
            params["file_format"] = dbutils.widgets.get("file_format") or "delta"
            params["alert_sender"] = dbutils.widgets.get("alert_sender") or "alerts@databricks.local"
            params["alert_recipients"] = [r.strip() for r in dbutils.widgets.get("alert_recipients").split(",")]
            params["smtp_host"] = dbutils.widgets.get("smtp_host") or "localhost"
            params["smtp_port"] = int(dbutils.widgets.get("smtp_port") or 25)
            params["dry_run"] = dbutils.widgets.get("dry_run").lower() in ("true", "1")
            return params
        except Exception:
            # Fall back to argparse if widgets not configured
            pass

    # Command line argument parser
    parser = argparse.ArgumentParser(description="Databricks Source Target Comparator Job")
    parser.add_argument("--source-path", required=False, default="", help="Path or Delta table name for source")
    parser.add_argument("--target-path", required=False, default="", help="Path or Delta table name for target")
    parser.add_argument("--key-columns", required=False, default="id", help="Comma-separated key columns")
    parser.add_argument("--file-format", required=False, default="delta", help="Format: delta, parquet, csv, etc.")
    parser.add_argument("--alert-sender", required=False, default="alerts@databricks.local", help="Sender email")
    parser.add_argument("--alert-recipients", required=False, default="admin@example.com", help="Comma-separated recipients")
    parser.add_argument("--smtp-host", required=False, default="localhost", help="SMTP server host")
    parser.add_argument("--smtp-port", required=False, type=int, default=25, help="SMTP server port")
    parser.add_argument("--dry-run", action="store_true", help="Dry run alert email sending")

    args, _ = parser.parse_known_args()

    params["source_path"] = args.source_path
    params["target_path"] = args.target_path
    params["key_columns"] = [k.strip() for k in args.key_columns.split(",") if k.strip()]
    params["file_format"] = args.file_format
    params["alert_sender"] = args.alert_sender
    params["alert_recipients"] = [r.strip() for r in args.alert_recipients.split(",") if r.strip()]
    params["smtp_host"] = args.smtp_host
    params["smtp_port"] = args.smtp_port
    params["dry_run"] = args.dry_run

    return params


def load_dataframe(spark: SparkSession, path_or_table: str, file_format: str = "delta"):
    """
    Load PySpark DataFrame from table or file path.
    """
    if file_format == "table" or "." in path_or_table and "/" not in path_or_table:
        return spark.read.table(path_or_table)
    elif file_format == "csv":
        return spark.read.option("header", "true").option("inferSchema", "true").csv(path_or_table)
    else:
        return spark.read.format(file_format).load(path_or_table)


def run_databricks_validation_job(
    spark: Optional[SparkSession] = None,
    source_df = None,
    target_df = None,
    config: Optional[Dict[str, Any]] = None
) -> Dict[str, Any]:
    """
    Main execution pipeline for Databricks validation:
    1. Reads source & target datasets.
    2. Compares schemas, row counts, and data discrepancies.
    3. Triggers alert mail when mismatches are detected.
    4. Returns full results payload.
    """
    if config is None:
        config = get_job_parameters()

    if spark is None:
        spark = get_spark_session()

    if source_df is None and config.get("source_path"):
        source_df = load_dataframe(spark, config["source_path"], config.get("file_format", "delta"))

    if target_df is None and config.get("target_path"):
        target_df = load_dataframe(spark, config["target_path"], config.get("file_format", "delta"))

    if source_df is None or target_df is None:
        raise ValueError("Both source and target datasets must be provided as DataFrames or paths.")

    key_columns = config.get("key_columns", ["id"])
    comparator = PySparkSourceTargetComparator()
    comparison_results = comparator.compare_dataframes(source_df, target_df, key_columns=key_columns)

    # Trigger alert mail if there are discrepancies or if configured
    send_alert = not comparison_results.get("is_identical", False)
    mail_status = None

    if send_alert or config.get("force_alert"):
        mailer = AlertMailer(
            smtp_host=config.get("smtp_host", "localhost"),
            smtp_port=config.get("smtp_port", 25)
        )
        mail_status = mailer.send_alert_email(
            job_name="Databricks Source-vs-Target Comparison",
            comparison_results=comparison_results,
            sender=config.get("alert_sender", "alerts@databricks.local"),
            recipients=config.get("alert_recipients", ["admin@example.com"]),
            dry_run=config.get("dry_run", True)
        )

    return {
        "comparison_results": comparison_results,
        "alert_dispatched": send_alert,
        "mail_status": mail_status
    }


if __name__ == "__main__":
    result = run_databricks_validation_job()
    print(json.dumps(result["comparison_results"], indent=2, default=str))
    if not result["comparison_results"].get("is_identical"):
        sys.exit(1)
    sys.exit(0)
