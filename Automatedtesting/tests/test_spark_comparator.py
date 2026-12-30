import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType
from src.spark_comparator import PySparkSourceTargetComparator
from src.alert_mailer import AlertMailer
from src.databricks_job import run_databricks_validation_job


@pytest.fixture(scope="session")
def spark():
    """Create local SparkSession for testing."""
    return SparkSession.builder \
        .master("local[1]") \
        .appName("DatabricksComparatorTest") \
        .getOrCreate()


def test_spark_comparator_identical_data(spark):
    schema = StructType([
        StructField("id", IntegerType(), True),
        StructField("name", StringType(), True),
        StructField("amount", DoubleType(), True)
    ])

    data = [(1, "Alice", 100.0), (2, "Bob", 200.5)]
    src_df = spark.createDataFrame(data, schema)
    tgt_df = spark.createDataFrame(data, schema)

    comparator = PySparkSourceTargetComparator()
    res = comparator.compare_dataframes(src_df, tgt_df, key_columns=["id"])

    assert res["is_identical"] is True
    assert res["source_row_count"] == 2
    assert res["target_row_count"] == 2
    assert res["mismatch_count"] == 0
    assert res["source_only_count"] == 0
    assert res["target_only_count"] == 0


def test_spark_comparator_mismatches_and_legacy_blank(spark):
    schema = StructType([
        StructField("id", IntegerType(), True),
        StructField("notes", StringType(), True),
        StructField("amount", DoubleType(), True)
    ])

    # ID 1: notes None vs "" (should match as legacy empty equivalent)
    # ID 2: amount 200.0 vs 200.0000000001 (should match within tolerance)
    # ID 3: amount 300.0 vs 350.0 (mismatch)
    src_data = [(1, None, 100.0), (2, "active", 200.0), (3, "pending", 300.0)]
    tgt_data = [(1, "", 100.0), (2, "active", 200.0000000001), (3, "pending", 350.0)]

    src_df = spark.createDataFrame(src_data, schema)
    tgt_df = spark.createDataFrame(tgt_data, schema)

    comparator = PySparkSourceTargetComparator()
    res = comparator.compare_dataframes(src_df, tgt_df, key_columns=["id"])

    assert res["is_identical"] is False
    assert res["mismatch_count"] == 1
    sample = res["sample_mismatches"]
    assert len(sample) == 1
    assert sample[0]["id"] == 3
    assert sample[0]["amount"]["source"] == 300.0
    assert sample[0]["amount"]["target"] == 350.0


def test_spark_comparator_missing_rows(spark):
    schema = StructType([
        StructField("id", IntegerType(), True),
        StructField("name", StringType(), True)
    ])

    src_data = [(1, "A"), (2, "B")]
    tgt_data = [(1, "A"), (3, "C")]

    src_df = spark.createDataFrame(src_data, schema)
    tgt_df = spark.createDataFrame(tgt_data, schema)

    comparator = PySparkSourceTargetComparator()
    res = comparator.compare_dataframes(src_df, tgt_df, key_columns=["id"])

    assert res["is_identical"] is False
    assert res["source_only_count"] == 1
    assert res["target_only_count"] == 1


def test_alert_mailer_payload_and_dry_run():
    mailer = AlertMailer()
    mock_results = {
        "is_identical": False,
        "source_row_count": 100,
        "target_row_count": 98,
        "source_only_count": 2,
        "target_only_count": 0,
        "mismatch_count": 3,
        "schema_comparison": {"is_schema_match": True},
        "sample_mismatches": [{"id": 42, "status": {"source": "ACTIVE", "target": "INACTIVE"}}]
    }

    send_res = mailer.send_alert_email(
        job_name="TestJob",
        comparison_results=mock_results,
        sender="alerts@test.com",
        recipients=["team@test.com"],
        dry_run=True
    )

    assert send_res["sent"] is True
    assert send_res["dry_run"] is True
    assert "FAILED" in send_res["subject"]


def test_run_databricks_validation_job(spark):
    schema = StructType([
        StructField("id", IntegerType(), True),
        StructField("score", DoubleType(), True)
    ])

    src_df = spark.createDataFrame([(1, 95.0)], schema)
    tgt_df = spark.createDataFrame([(1, 80.0)], schema)

    config = {
        "key_columns": ["id"],
        "alert_sender": "alerts@databricks.local",
        "alert_recipients": ["ops@databricks.local"],
        "dry_run": True
    }

    job_result = run_databricks_validation_job(
        spark=spark,
        source_df=src_df,
        target_df=tgt_df,
        config=config
    )

    assert job_result["alert_dispatched"] is True
    assert job_result["mail_status"]["sent"] is True
    assert job_result["mail_status"]["dry_run"] is True
    assert job_result["comparison_results"]["mismatch_count"] == 1
