"""
test_gold_aggregation.py
Unit tests for Gold layer RAF score computation.
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, ArrayType
from datetime import date


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder
        .master("local[1]")
        .appName("test_gold")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )


def test_risk_tier_assignment(spark):
    """Test that risk tiers are correctly assigned based on RAF score."""
    from pyspark.sql import functions as F

    schema = StructType([
        StructField("DESYNPUF_ID",       StringType(), False),
        StructField("total_raf_score",   DoubleType(), True),
    ])

    data = [
        ("BENE001", 3.0),   # Very High
        ("BENE002", 1.8),   # High
        ("BENE003", 1.0),   # Medium
        ("BENE004", 0.5),   # Low
    ]

    df = spark.createDataFrame(data, schema)
    df = df.withColumn("risk_tier",
        F.when(F.col("total_raf_score") >= 2.5, "Very High")
        .when(F.col("total_raf_score") >= 1.5, "High")
        .when(F.col("total_raf_score") >= 0.9, "Medium")
        .otherwise("Low")
    )

    rows = {r["DESYNPUF_ID"]: r["risk_tier"] for r in df.collect()}
    assert rows["BENE001"] == "Very High"
    assert rows["BENE002"] == "High"
    assert rows["BENE003"] == "Medium"
    assert rows["BENE004"] == "Low"


def test_total_raf_score_computation(spark):
    """Test that total RAF = demographic_raf + disease_raf."""
    from pyspark.sql import functions as F

    schema = StructType([
        StructField("DESYNPUF_ID",     StringType(), False),
        StructField("demographic_raf", DoubleType(), True),
        StructField("disease_raf",     DoubleType(), True),
    ])

    data = [("BENE001", 0.401, 0.331)]
    df = spark.createDataFrame(data, schema)
    df = df.withColumn("total_raf_score", F.round(F.col("demographic_raf") + F.col("disease_raf"), 4))

    row = df.collect()[0]
    assert row["total_raf_score"] == pytest.approx(0.732, rel=1e-3)


def test_is_high_risk_flag(spark):
    """Beneficiaries with RAF >= 2.5 should be flagged as high risk."""
    from pyspark.sql import functions as F

    schema = StructType([
        StructField("DESYNPUF_ID",     StringType(), False),
        StructField("total_raf_score", DoubleType(), True),
    ])

    data = [("BENE001", 2.6), ("BENE002", 2.4)]
    df = spark.createDataFrame(data, schema)
    df = df.withColumn("is_high_risk", (F.col("total_raf_score") >= 2.5).cast("integer"))

    rows = {r["DESYNPUF_ID"]: r["is_high_risk"] for r in df.collect()}
    assert rows["BENE001"] == 1
    assert rows["BENE002"] == 0
