"""
test_bronze_transform.py
Unit tests for Bronze layer transformations.
"""

import pytest
from unittest.mock import MagicMock, patch
from datetime import date
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

from src.transformation.bronze_transform import ingest_beneficiary, _write_delta


@pytest.fixture(scope="session")
def spark():
    """Local Spark session for testing (no Delta Lake, uses Parquet)."""
    return (
        SparkSession.builder
        .master("local[1]")
        .appName("test_bronze")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )


def test_beneficiary_date_parsing(spark):
    """Test that birth/death dates are correctly parsed from yyyyMMdd strings."""
    data = [("BENE001", "19300101", "20081201", 1, 1)]
    schema = StructType([
        StructField("DESYNPUF_ID",    StringType(), False),
        StructField("BENE_BIRTH_DT",  StringType(), True),
        StructField("BENE_DEATH_DT",  StringType(), True),
        StructField("BENE_SEX_IDENT_CD", IntegerType(), True),
        StructField("BENE_RACE_CD",   IntegerType(), True),
    ])

    from pyspark.sql import functions as F
    df = spark.createDataFrame(data, schema)
    df = df.withColumn("birth_date", F.to_date(F.col("BENE_BIRTH_DT"), "yyyyMMdd"))
    df = df.withColumn("death_date", F.to_date(F.col("BENE_DEATH_DT"), "yyyyMMdd"))
    df = df.withColumn("is_deceased", F.col("death_date").isNotNull().cast("integer"))

    row = df.collect()[0]
    assert row["birth_date"] == date(1930, 1, 1)
    assert row["death_date"] == date(2008, 12, 1)
    assert row["is_deceased"] == 1


def test_beneficiary_no_death_date(spark):
    """Beneficiary with null death date should have is_deceased = 0."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructType, StructField, StringType

    data = [("BENE002", "19450601", None)]
    schema = StructType([
        StructField("DESYNPUF_ID",   StringType(), False),
        StructField("BENE_BIRTH_DT", StringType(), True),
        StructField("BENE_DEATH_DT", StringType(), True),
    ])

    df = spark.createDataFrame(data, schema)
    df = df.withColumn("birth_date", F.to_date(F.col("BENE_BIRTH_DT"), "yyyyMMdd"))
    df = df.withColumn("death_date", F.to_date(F.col("BENE_DEATH_DT"), "yyyyMMdd"))
    df = df.withColumn("is_deceased", F.col("death_date").isNotNull().cast("integer"))

    row = df.collect()[0]
    assert row["death_date"] is None
    assert row["is_deceased"] == 0


def test_inpatient_claim_year_month(spark):
    """Test year/month extraction from claim dates."""
    from pyspark.sql import functions as F

    data = [("BENE001", "CLM001", "20080315", "20080320")]
    schema = StructType([
        StructField("DESYNPUF_ID",    StringType(), False),
        StructField("CLM_ID",         StringType(), False),
        StructField("CLM_FROM_DT",    StringType(), True),
        StructField("CLM_THRU_DT",    StringType(), True),
    ])

    df = spark.createDataFrame(data, schema)
    df = df.withColumn("claim_from_date", F.to_date(F.col("CLM_FROM_DT"), "yyyyMMdd"))
    df = df.withColumn("claim_year",  F.year("claim_from_date"))
    df = df.withColumn("claim_month", F.month("claim_from_date"))

    row = df.collect()[0]
    assert row["claim_year"] == 2008
    assert row["claim_month"] == 3
