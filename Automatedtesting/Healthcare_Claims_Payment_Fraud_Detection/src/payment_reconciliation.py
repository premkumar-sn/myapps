"""
Gold Payment Reconciliation Module.
Reconciles claims and payments based on explicit business rules and strict priority:
1. STATUS_MISMATCH:
   - Rejected claim marked as PAID or partially paid.
2. OVER_APPROVED:
   - Approved amount > claim amount.
3. PARTIALLY_PAID:
   - Approved amount > paid amount (when paid_amount is populated) OR payment_status is 'PARTIALLY_PAID'.
4. UNPAID:
   - Approved claim with payment_status 'UNPAID' or missing payment details.
5. REVIEW_REQUIRED:
   - Payment date earlier than claim date, or negative amounts.
6. MATCHED:
   - Approved amount equals paid amount and payment status is PAID.
7. NOT_EVALUABLE:
   - Actual payment information (payment_status, paid_amount) is completely unavailable.

Writes results to Delta table: main.default.gold_payment_reconciliation.
"""

from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .audit_logging import StructuredLogger


class PaymentReconciliationService:
    """Executes rule-based payment reconciliation on Silver claims."""

    def __init__(
        self,
        spark: SparkSession,
        silver_table: str = "main.default.silver_healthcare_claims",
        reconciliation_table: str = "main.default.gold_payment_reconciliation",
    ):
        self.spark = spark
        self.silver_table = silver_table
        self.reconciliation_table = reconciliation_table
        self.logger = StructuredLogger("PaymentReconciliationService")

    def reconcile(self, silver_df: DataFrame) -> DataFrame:
        """
        Applies prioritized reconciliation business logic on Silver claims.
        """
        # Condition 1: Review Required (e.g. payment before claim date)
        cond_review = (
            (F.col("payment_date").isNotNull() & F.col("claim_date").isNotNull() & (F.col("payment_date") < F.col("claim_date"))) |
            (F.col("claim_amount") < 0)
        )

        # Condition 2: Status Mismatch (rejected claims marked paid)
        cond_status_mismatch = (
            (F.col("claim_status") == "REJECTED") &
            (
                (F.col("payment_status").isin("PAID", "PARTIALLY_PAID")) |
                (F.col("paid_amount").isNotNull() & (F.col("paid_amount") > 0))
            )
        )

        # Condition 3: Over Approved (approved amount > claim amount)
        cond_over_approved = (
            F.col("approved_amount").isNotNull() &
            (F.col("approved_amount") > F.col("claim_amount"))
        )

        # Condition 4: Partially Paid
        cond_partially_paid = (
            (F.col("payment_status") == "PARTIALLY_PAID") |
            (
                F.col("paid_amount").isNotNull() &
                F.col("approved_amount").isNotNull() &
                (F.col("paid_amount") > 0) &
                (F.col("paid_amount") < F.col("approved_amount"))
            )
        )

        # Condition 5: Unpaid approved claims
        cond_unpaid = (
            (F.col("claim_status") == "APPROVED") &
            (
                (F.col("payment_status") == "UNPAID") |
                (F.col("payment_status").isNull() & F.col("paid_amount").isNull()) |
                (F.col("paid_amount") == 0)
            )
        )

        # Condition 6: Not Evaluable (monetary payment reconciliation when payment info unavailable)
        cond_not_evaluable = (
            F.col("payment_status").isNull() &
            F.col("paid_amount").isNull() &
            F.col("payment_reference").isNull()
        )

        # Condition 7: Matched
        cond_matched = (
            (F.col("claim_status") == "APPROVED") &
            (
                (F.col("payment_status") == "PAID") |
                (F.col("paid_amount").isNotNull() & (F.col("paid_amount") == F.col("approved_amount")))
            )
        )

        # Prioritized case evaluation
        reconciliation_status_expr = (
            F.when(cond_review, F.lit("REVIEW_REQUIRED"))
            .when(cond_status_mismatch, F.lit("STATUS_MISMATCH"))
            .when(cond_over_approved, F.lit("OVER_APPROVED"))
            .when(cond_partially_paid, F.lit("PARTIALLY_PAID"))
            .when(cond_unpaid, F.lit("UNPAID"))
            .when(cond_matched, F.lit("MATCHED"))
            .when(cond_not_evaluable, F.lit("NOT_EVALUABLE"))
            .otherwise(F.lit("REVIEW_REQUIRED"))
        )

        reconciled_df = (
            silver_df
            .withColumn("reconciliation_status", reconciliation_status_expr)
            .withColumn(
                "reconciliation_variance",
                F.coalesce(F.col("approved_amount"), F.lit(0.00)) - F.coalesce(F.col("paid_amount"), F.lit(0.00)),
            )
            .withColumn("reconciliation_timestamp", F.current_timestamp())
        )

        return reconciled_df

    def process(self) -> DataFrame:
        """Reads Silver, computes reconciliation, and writes to Gold Delta table."""
        self.logger.info("Starting Gold payment reconciliation")
        silver_df = self.spark.table(self.silver_table)
        reconciled_df = self.reconcile(silver_df)
        reconciled_df.write.format("delta").mode("overwrite").saveAsTable(self.reconciliation_table)
        self.logger.info("Payment reconciliation finished", count=reconciled_df.count())
        return reconciled_df
