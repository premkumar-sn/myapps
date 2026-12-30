"""
PySpark Source-Versus-Target Comparator module.
Provides robust DataFrame comparison suitable for Databricks workflows,
supporting schema alignment, row count validation, tolerance for floating point numbers,
and normalization of legacy blank/null values.
"""

from typing import Dict, Any, List, Optional
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import NumericType, StringType


class PySparkSourceTargetComparator:
    """
    Comparator to validate source versus target PySpark DataFrames.
    Identifies count mismatches, schema differences, row-level mismatches,
    and missing keys across both datasets.
    """

    def __init__(self, tolerance: float = 1e-9):
        self.tolerance = tolerance

    def compare_schemas(self, source_df: DataFrame, target_df: DataFrame) -> Dict[str, Any]:
        """
        Compare schemas between source and target DataFrames.
        """
        source_fields = {field.name: field.dataType.simpleString() for field in source_df.schema.fields}
        target_fields = {field.name: field.dataType.simpleString() for field in target_df.schema.fields}

        source_only_cols = sorted(list(set(source_fields.keys()) - set(target_fields.keys())))
        target_only_cols = sorted(list(set(target_fields.keys()) - set(source_fields.keys())))
        common_cols = sorted(list(set(source_fields.keys()).intersection(set(target_fields.keys()))))

        data_type_mismatches = {}
        for col in common_cols:
            if source_fields[col] != target_fields[col]:
                data_type_mismatches[col] = {
                    "source_type": source_fields[col],
                    "target_type": target_fields[col]
                }

        is_match = (len(source_only_cols) == 0 and len(target_only_cols) == 0 and len(data_type_mismatches) == 0)

        return {
            "is_schema_match": is_match,
            "source_only_columns": source_only_cols,
            "target_only_columns": target_only_cols,
            "data_type_mismatches": data_type_mismatches,
            "common_columns": common_cols
        }

    def compare_dataframes(
        self,
        source_df: DataFrame,
        target_df: DataFrame,
        key_columns: List[str],
        value_columns: Optional[List[str]] = None
    ) -> Dict[str, Any]:
        """
        Execute comprehensive source vs target DataFrame comparison on Databricks/PySpark.
        """
        schema_result = self.compare_schemas(source_df, target_df)

        source_count = source_df.count()
        target_count = target_df.count()

        # If value_columns not provided, use common columns minus keys
        if value_columns is None:
            common_cols = schema_result["common_columns"]
            value_columns = [col for col in common_cols if col not in key_columns]

        # Aliasing to avoid column ambiguity
        src = source_df.alias("src")
        tgt = target_df.alias("tgt")

        # Join condition
        join_cond = [F.col(f"src.{k}") == F.col(f"tgt.{k}") for k in key_columns]

        joined_df = src.join(tgt, on=join_cond, how="full_outer")

        # Missing records check
        source_pk_null = None
        for k in key_columns:
            cond = F.col(f"src.{k}").isNull()
            source_pk_null = cond if source_pk_null is None else (source_pk_null | cond)

        target_pk_null = None
        for k in key_columns:
            cond = F.col(f"tgt.{k}").isNull()
            target_pk_null = cond if target_pk_null is None else (target_pk_null | cond)

        target_only_df = joined_df.filter(source_pk_null)
        source_only_df = joined_df.filter(target_pk_null)

        target_only_count = target_only_df.count()
        source_only_count = source_only_df.count()

        # In both DataFrames
        matched_keys_df = joined_df.filter(~source_pk_null & ~target_pk_null)

        # Build column diff expressions
        diff_conditions = []
        for col_name in value_columns:
            s_col = F.col(f"src.{col_name}")
            t_col = F.col(f"tgt.{col_name}")

            # Legacy equivalent check: treat None and empty string/whitespace as equal
            both_empty_or_null = (
                (s_col.isNull() | (F.trim(s_col.cast(StringType())) == "")) &
                (t_col.isNull() | (F.trim(t_col.cast(StringType())) == ""))
            )

            # Floating point tolerance check if numeric
            is_numeric = False
            for f in source_df.schema.fields:
                if f.name == col_name and isinstance(f.dataType, NumericType):
                    is_numeric = True
                    break

            if is_numeric:
                numeric_diff = F.abs(s_col - t_col) > self.tolerance
                mismatch_condition = (~both_empty_or_null) & (
                    (s_col.isNull() & t_col.isNotNull()) |
                    (s_col.isNotNull() & t_col.isNull()) |
                    numeric_diff
                )
            else:
                mismatch_condition = (~both_empty_or_null) & (
                    (s_col.isNull() & t_col.isNotNull()) |
                    (s_col.isNotNull() & t_col.isNull()) |
                    (s_col != t_col)
                )

            diff_conditions.append(
                F.when(mismatch_condition, F.struct(s_col.alias("source"), t_col.alias("target"))).otherwise(None).alias(col_name)
            )

        # Select key columns and mismatch flags
        select_exprs = [F.col(f"src.{k}").alias(k) for k in key_columns] + diff_conditions
        mismatch_evaluated_df = matched_keys_df.select(*select_exprs)

        # Filter rows having at least one mismatch
        any_diff_expr = None
        for col_name in value_columns:
            has_diff = F.col(col_name).isNotNull()
            any_diff_expr = has_diff if any_diff_expr is None else (any_diff_expr | has_diff)

        if any_diff_expr is not None:
            records_with_mismatches_df = mismatch_evaluated_df.filter(any_diff_expr)
            mismatch_count = records_with_mismatches_df.count()
            # Collect sample of mismatches (up to 100 rows for alerts/reporting)
            sample_mismatches = [row.asDict(recursive=True) for row in records_with_mismatches_df.limit(100).collect()]
        else:
            records_with_mismatches_df = None
            mismatch_count = 0
            sample_mismatches = []

        is_identical = (
            schema_result["is_schema_match"] and
            source_count == target_count and
            source_only_count == 0 and
            target_only_count == 0 and
            mismatch_count == 0
        )

        return {
            "is_identical": is_identical,
            "schema_comparison": schema_result,
            "source_row_count": source_count,
            "target_row_count": target_count,
            "source_only_count": source_only_count,
            "target_only_count": target_only_count,
            "mismatch_count": mismatch_count,
            "sample_mismatches": sample_mismatches
        }
