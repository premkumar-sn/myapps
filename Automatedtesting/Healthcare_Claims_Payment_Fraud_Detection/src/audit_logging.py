"""
Audit logging and pipeline execution tracking module.
Supports structured JSON logging and writes run metrics to Delta table:
main.default.pipeline_execution_audit.
"""

import json
import logging
import sys
import uuid
from datetime import datetime
from typing import Any, Dict, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


class StructuredLogger:
    """Structured JSON logger for pipeline execution."""

    def __init__(self, name: str = "HealthcareClaimsPipeline"):
        self.logger = logging.getLogger(name)
        if not self.logger.handlers:
            handler = logging.StreamHandler(sys.stdout)
            handler.setFormatter(logging.Formatter("%(message)s"))
            self.logger.addHandler(handler)
            self.logger.setLevel(logging.INFO)

    def _format(self, level: str, message: str, context: Optional[Dict[str, Any]] = None) -> str:
        payload = {
            "timestamp": datetime.utcnow().isoformat(),
            "level": level,
            "message": message,
            "context": context or {},
        }
        return json.dumps(payload)

    def info(self, message: str, **kwargs: Any) -> None:
        self.logger.info(self._format("INFO", message, kwargs))

    def warning(self, message: str, **kwargs: Any) -> None:
        self.logger.warning(self._format("WARNING", message, kwargs))

    def error(self, message: str, **kwargs: Any) -> None:
        self.logger.error(self._format("ERROR", message, kwargs))


class PipelineAuditLogger:
    """Logs pipeline execution lifecycle to Delta table main.default.pipeline_execution_audit."""

    AUDIT_SCHEMA = StructType([
        StructField("run_id", StringType(), False),
        StructField("pipeline_name", StringType(), False),
        StructField("start_time", TimestampType(), False),
        StructField("end_time", TimestampType(), True),
        StructField("execution_status", StringType(), False),
        StructField("records_processed", LongType(), True),
        StructField("error_message", StringType(), True),
    ])

    def __init__(
        self,
        spark: SparkSession,
        table_name: str = "main.default.pipeline_execution_audit",
        pipeline_name: str = "healthcare_claims_pipeline",
    ):
        self.spark = spark
        self.table_name = table_name
        self.pipeline_name = pipeline_name
        self.logger = StructuredLogger("PipelineAuditLogger")
        self.run_id: Optional[str] = None
        self.start_time: Optional[datetime] = None

    def start_pipeline(self, run_id: Optional[str] = None) -> str:
        self.run_id = run_id or str(uuid.uuid4())
        self.start_time = datetime.utcnow()
        self.logger.info(
            "Pipeline started",
            run_id=self.run_id,
            pipeline_name=self.pipeline_name,
            start_time=self.start_time.isoformat(),
        )
        self._write_audit_record(
            run_id=self.run_id,
            end_time=None,
            status="STARTED",
            records_processed=0,
            error_message=None,
        )
        return self.run_id

    def complete_pipeline(self, records_processed: int = 0) -> None:
        end_time = datetime.utcnow()
        self.logger.info(
            "Pipeline completed successfully",
            run_id=self.run_id,
            pipeline_name=self.pipeline_name,
            records_processed=records_processed,
            duration_seconds=(end_time - self.start_time).total_seconds() if self.start_time else 0,
        )
        self._write_audit_record(
            run_id=self.run_id or str(uuid.uuid4()),
            end_time=end_time,
            status="SUCCESS",
            records_processed=records_processed,
            error_message=None,
        )

    def fail_pipeline(self, error: Exception, records_processed: int = 0) -> None:
        end_time = datetime.utcnow()
        err_msg = str(error)
        self.logger.error(
            "Pipeline execution failed",
            run_id=self.run_id,
            pipeline_name=self.pipeline_name,
            error=err_msg,
        )
        self._write_audit_record(
            run_id=self.run_id or str(uuid.uuid4()),
            end_time=end_time,
            status="FAILED",
            records_processed=records_processed,
            error_message=err_msg,
        )

    def _write_audit_record(
        self,
        run_id: str,
        end_time: Optional[datetime],
        status: str,
        records_processed: int,
        error_message: Optional[str],
    ) -> None:
        try:
            row_data = [(
                run_id,
                self.pipeline_name,
                self.start_time or datetime.utcnow(),
                end_time,
                status,
                int(records_processed) if records_processed is not None else 0,
                error_message,
            )]
            df = self.spark.createDataFrame(row_data, schema=self.AUDIT_SCHEMA)

            # Idempotent write / merge into audit table
            try:
                from delta.tables import DeltaTable
                if DeltaTable.isDeltaTable(self.spark, self.table_name) or self._table_exists(self.table_name):
                    delta_tbl = DeltaTable.forName(self.spark, self.table_name)
                    (
                        delta_tbl.alias("target")
                        .merge(
                            df.alias("source"),
                            "target.run_id = source.run_id AND target.pipeline_name = source.pipeline_name",
                        )
                        .whenMatchedUpdateAll()
                        .whenNotMatchedInsertAll()
                        .execute()
                    )
                else:
                    df.write.format("delta").mode("append").saveAsTable(self.table_name)
            except Exception:
                # Fallback for environments without delta table already created or in unit-test mock
                df.write.format("delta").mode("append").saveAsTable(self.table_name)
        except Exception as ex:
            self.logger.warning("Could not write to pipeline audit table", error=str(ex))

    def _table_exists(self, table_name: str) -> bool:
        try:
            return self.spark.catalog.tableExists(table_name)
        except Exception:
            return False
