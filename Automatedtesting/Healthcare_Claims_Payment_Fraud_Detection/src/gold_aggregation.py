"""
Gold Business Reporting Aggregation Module.
Generates Delta Lake reporting tables:
1. main.default.gold_claims_summary
   - Total claims
   - Total claimed amount
   - Total approved amount
   - Approved claims count
   - Rejected claims count
   - Pending claims count
2. main.default.gold_provider_summary
   - Provider ID
   - Total claims
   - Total claimed amount
   - Total approved amount
   - High-risk claims count
3. main.default.gold_fraud_summary
   - Total suspicious claims
   - High-risk claims
   - Medium-risk claims
   - Low-risk claims
   - Fraud indicator counts
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from .audit_logging import StructuredLogger


class GoldAggregationService:
    """Builds business summary aggregation tables in Gold Delta Lake."""

    def __init__(
        self,
        spark: SparkSession,
        silver_table: str = "main.default.silver_healthcare_claims",
        fraud_table: str = "main.default.gold_fraud_detection",
        claims_summary_table: str = "main.default.gold_claims_summary",
        provider_summary_table: str = "main.default.gold_provider_summary",
        fraud_summary_table: str = "main.default.gold_fraud_summary",
    ):
        self.spark = spark
        self.silver_table = silver_table
        self.fraud_table = fraud_table
        self.claims_summary_table = claims_summary_table
        self.provider_summary_table = provider_summary_table
        self.fraud_summary_table = fraud_summary_table
        self.logger = StructuredLogger("GoldAggregationService")

    def build_claims_summary(self, silver_df: DataFrame) -> DataFrame:
        """Aggregates overall claims totals and statuses."""
        return silver_df.agg(
            F.count("claim_id").alias("total_claims"),
            F.coalesce(F.sum("claim_amount"), F.lit(0.00)).cast(DecimalType(18, 2)).alias("total_claimed_amount"),
            F.coalesce(F.sum("approved_amount"), F.lit(0.00)).cast(DecimalType(18, 2)).alias("total_approved_amount"),
            F.count(F.when(F.col("claim_status") == "APPROVED", 1)).alias("approved_claims"),
            F.count(F.when(F.col("claim_status") == "REJECTED", 1)).alias("rejected_claims"),
            F.count(F.when(F.col("claim_status") == "PENDING", 1)).alias("pending_claims"),
        ).withColumn("generation_timestamp", F.current_timestamp())

    def build_provider_summary(self, silver_df: DataFrame, fraud_df: DataFrame) -> DataFrame:
        """Aggregates claims and high-risk claim volume per healthcare provider."""
        high_risk_df = (
            fraud_df.filter(F.col("fraud_risk_level") == "HIGH")
            .groupBy("provider_id")
            .agg(F.count("claim_id").alias("high_risk_claims"))
        )

        provider_base = silver_df.groupBy("provider_id").agg(
            F.count("claim_id").alias("total_claims"),
            F.coalesce(F.sum("claim_amount"), F.lit(0.00)).cast(DecimalType(18, 2)).alias("total_claimed_amount"),
            F.coalesce(F.sum("approved_amount"), F.lit(0.00)).cast(DecimalType(18, 2)).alias("total_approved_amount"),
        )

        return (
            provider_base.join(high_risk_df, on="provider_id", how="left")
            .withColumn("high_risk_claims", F.coalesce(F.col("high_risk_claims"), F.lit(0)))
            .withColumn("generation_timestamp", F.current_timestamp())
        )

    def build_fraud_summary(self, fraud_df: DataFrame) -> DataFrame:
        """Aggregates fraud metrics and indicator counts."""
        return fraud_df.agg(
            F.count(F.when(F.col("fraud_score") > 0, 1)).alias("total_suspicious_claims"),
            F.count(F.when(F.col("fraud_risk_level") == "HIGH", 1)).alias("high_risk_claims"),
            F.count(F.when(F.col("fraud_risk_level") == "MEDIUM", 1)).alias("medium_risk_claims"),
            F.count(F.when(F.col("fraud_risk_level") == "LOW", 1)).alias("low_risk_claims"),
            F.count(F.when(F.col("fraud_rule").contains("RULE_1_HIGH_VALUE"), 1)).alias("rule_1_high_value_count"),
            F.count(F.when(F.col("fraud_rule").contains("RULE_2_DUPLICATE_CLAIM"), 1)).alias("rule_2_duplicate_count"),
            F.count(F.when(F.col("fraud_rule").contains("RULE_3_OVER_APPROVED"), 1)).alias("rule_3_over_approved_count"),
            F.count(F.when(F.col("fraud_rule").contains("RULE_4_SAME_PATIENT_PROVIDER_SAME_DAY"), 1)).alias("rule_4_same_day_count"),
            F.count(F.when(F.col("fraud_rule").contains("RULE_5_FREQUENCY_EXCEEDED_30D"), 1)).alias("rule_5_frequency_count"),
            F.count(F.when(F.col("fraud_rule").contains("RULE_6_REJECTED_CLAIM_PAID"), 1)).alias("rule_6_rejected_paid_count"),
        ).withColumn("generation_timestamp", F.current_timestamp())

    def process(self) -> None:
        """Reads Silver and Fraud tables, computes all summaries and saves to Gold."""
        self.logger.info("Starting Gold summary aggregations")
        silver_df = self.spark.table(self.silver_table)
        fraud_df = self.spark.table(self.fraud_table)

        claims_sum_df = self.build_claims_summary(silver_df)
        claims_sum_df.write.format("delta").mode("overwrite").saveAsTable(self.claims_summary_table)

        provider_sum_df = self.build_provider_summary(silver_df, fraud_df)
        provider_sum_df.write.format("delta").mode("overwrite").saveAsTable(self.provider_summary_table)

        fraud_sum_df = self.build_fraud_summary(fraud_df)
        fraud_sum_df.write.format("delta").mode("overwrite").saveAsTable(self.fraud_summary_table)

        self.logger.info("Gold summary aggregations completed successfully")
