"""
Gold Fraud Detection Module.
Evaluates rule-based suspicious activity indicators on claims:
- RULE 1: High-value claim (claim_amount > 50,000) -> Weight: 25
- RULE 2: Duplicate claim IDs detected -> Weight: 30
- RULE 3: Approved amount greater than claimed amount -> Weight: 25
- RULE 4: Multiple claims from same patient and provider on the same date -> Weight: 20
- RULE 5: High claim frequency (>5 claims for same patient within rolling 30-day window) -> Weight: 30
- RULE 6: Rejected claims marked as paid -> Weight: 20

Deterministic scoring capped at 100.
Risk classification:
- LOW: 0 - 29
- MEDIUM: 30 - 59
- HIGH: 60 - 100

Writes results to Delta table: main.default.gold_fraud_detection.
"""

from typing import Optional

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from .audit_logging import StructuredLogger


class FraudDetectionService:
    """Detects suspicious claims patterns using deterministic rule-based scoring."""

    def __init__(
        self,
        spark: SparkSession,
        silver_table: str = "main.default.silver_healthcare_claims",
        duplicate_table: str = "main.default.silver_duplicate_claims",
        fraud_table: str = "main.default.gold_fraud_detection",
    ):
        self.spark = spark
        self.silver_table = silver_table
        self.duplicate_table = duplicate_table
        self.fraud_table = fraud_table
        self.logger = StructuredLogger("FraudDetectionService")

    def detect_fraud(
        self,
        silver_df: DataFrame,
        duplicates_df: Optional[DataFrame] = None,
    ) -> DataFrame:
        """
        Applies Rules 1 through 6, aggregates weights, caps at 100, and assigns risk level.
        """
        # Rule 1: High-value claim > 50,000 (Weight: 25)
        df_r1 = silver_df.withColumn(
            "r1_high_value",
            F.when(F.col("claim_amount") > 50000.00, F.lit(25)).otherwise(F.lit(0)),
        )

        # Rule 2: Duplicate claim IDs (Weight: 30)
        # Check if duplicates_df is provided or query duplicate_table
        duplicate_claim_ids = []
        if duplicates_df is not None:
            duplicate_claim_ids = [row["claim_id"] for row in duplicates_df.select("claim_id").distinct().collect()]
        else:
            try:
                if self.spark.catalog.tableExists(self.duplicate_table):
                    dup_tbl = self.spark.table(self.duplicate_table)
                    duplicate_claim_ids = [row["claim_id"] for row in dup_tbl.select("claim_id").distinct().collect()]
            except Exception:
                pass

        if duplicate_claim_ids:
            df_r2 = df_r1.withColumn(
                "r2_duplicate",
                F.when(F.col("claim_id").isin(duplicate_claim_ids), F.lit(30)).otherwise(F.lit(0)),
            )
        else:
            df_r2 = df_r1.withColumn("r2_duplicate", F.lit(0))

        # Rule 3: Approved amount > claim amount (Weight: 25)
        df_r3 = df_r2.withColumn(
            "r3_over_approved",
            F.when(
                F.col("approved_amount").isNotNull() & (F.col("approved_amount") > F.col("claim_amount")),
                F.lit(25),
            ).otherwise(F.lit(0)),
        )

        # Rule 4: Multiple claims same patient and provider on the same date (Weight: 20)
        patient_provider_date_window = Window.partitionBy("patient_id", "provider_id", "claim_date")
        df_r4 = df_r3.withColumn(
            "same_day_pp_count",
            F.count("claim_id").over(patient_provider_date_window),
        ).withColumn(
            "r4_same_day_pp",
            F.when(F.col("same_day_pp_count") > 1, F.lit(20)).otherwise(F.lit(0)),
        )

        # Rule 5: Rolling 30-day window claim frequency > 5 for the same patient (Weight: 30)
        # Cast claim_date to timestamp epoch in seconds for range window
        seconds_in_day = 86400
        df_with_ts = df_r4.withColumn(
            "claim_date_sec",
            F.unix_timestamp(F.col("claim_date")),
        )

        rolling_30d_window = (
            Window.partitionBy("patient_id")
            .orderBy("claim_date_sec")
            .rangeBetween(-30 * seconds_in_day, 0)
        )

        df_r5 = df_with_ts.withColumn(
            "claims_in_30d",
            F.count("claim_id").over(rolling_30d_window),
        ).withColumn(
            "r5_high_frequency_30d",
            F.when(F.col("claims_in_30d") > 5, F.lit(30)).otherwise(F.lit(0)),
        )

        # Rule 6: Rejected claims marked as paid (Weight: 20)
        df_r6 = df_r5.withColumn(
            "r6_rejected_paid",
            F.when(
                (F.col("claim_status") == "REJECTED") &
                (
                    (F.col("payment_status").isin("PAID", "PARTIALLY_PAID")) |
                    (F.col("paid_amount").isNotNull() & (F.col("paid_amount") > 0))
                ),
                F.lit(20),
            ).otherwise(F.lit(0)),
        )

        # Compile fraud rules triggered list
        rules_triggered_expr = F.concat_ws(
            ", ",
            F.when(F.col("r1_high_value") > 0, F.lit("RULE_1_HIGH_VALUE")).otherwise(None),
            F.when(F.col("r2_duplicate") > 0, F.lit("RULE_2_DUPLICATE_CLAIM")).otherwise(None),
            F.when(F.col("r3_over_approved") > 0, F.lit("RULE_3_OVER_APPROVED")).otherwise(None),
            F.when(F.col("r4_same_day_pp") > 0, F.lit("RULE_4_SAME_PATIENT_PROVIDER_SAME_DAY")).otherwise(None),
            F.when(F.col("r5_high_frequency_30d") > 0, F.lit("RULE_5_FREQUENCY_EXCEEDED_30D")).otherwise(None),
            F.when(F.col("r6_rejected_paid") > 0, F.lit("RULE_6_REJECTED_CLAIM_PAID")).otherwise(None),
        )

        # Compute raw total score and cap at 100
        raw_score_expr = (
            F.col("r1_high_value") +
            F.col("r2_duplicate") +
            F.col("r3_over_approved") +
            F.col("r4_same_day_pp") +
            F.col("r5_high_frequency_30d") +
            F.col("r6_rejected_paid")
        )

        score_expr = F.least(raw_score_expr, F.lit(100))

        risk_level_expr = (
            F.when(score_expr >= 60, F.lit("HIGH"))
            .when(score_expr >= 30, F.lit("MEDIUM"))
            .otherwise(F.lit("LOW"))
        )

        output_df = (
            df_r6
            .withColumn("fraud_rule", F.when(rules_triggered_expr != "", rules_triggered_expr).otherwise(F.lit("NONE")))
            .withColumn("fraud_score", score_expr)
            .withColumn("fraud_risk_level", risk_level_expr)
            .withColumn("fraud_detected_timestamp", F.current_timestamp())
            .select(
                "claim_id",
                "patient_id",
                "provider_id",
                "claim_date",
                "claim_amount",
                "approved_amount",
                "claim_status",
                "payment_status",
                "fraud_rule",
                "fraud_score",
                "fraud_risk_level",
                "fraud_detected_timestamp",
            )
        )

        return output_df

    def process(self) -> DataFrame:
        """Reads Silver, evaluates fraud indicators, and writes to Gold Delta table."""
        self.logger.info("Starting Gold fraud detection")
        silver_df = self.spark.table(self.silver_table)
        fraud_df = self.detect_fraud(silver_df)
        fraud_df.write.format("delta").mode("overwrite").saveAsTable(self.fraud_table)
        self.logger.info(
            "Gold fraud detection completed",
            total_evaluated=fraud_df.count(),
            high_risk_count=fraud_df.filter(F.col("fraud_risk_level") == "HIGH").count(),
        )
        return fraud_df
