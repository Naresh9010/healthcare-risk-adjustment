"""
test_silver_transform.py
Unit tests for Silver layer HCC mapping logic.
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

from src.transformation.silver_transform import HCC_MAPPING, HCC_RAF_WEIGHTS, map_icd_to_hcc


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder
        .master("local[1]")
        .appName("test_silver")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )


def test_hcc_mapping_completeness():
    """Every HCC in HCC_MAPPING should have a RAF weight."""
    for icd, (hcc, _) in HCC_MAPPING.items():
        assert hcc in HCC_RAF_WEIGHTS, f"HCC {hcc} (from ICD {icd}) has no RAF weight"


def test_raf_weights_positive():
    """All RAF weights should be positive numbers."""
    for hcc, weight in HCC_RAF_WEIGHTS.items():
        assert weight > 0, f"RAF weight for {hcc} should be positive, got {weight}"


def test_hcc_mapping_known_code():
    """ICD 25000 (Diabetes) should map to HCC19."""
    hcc, desc = HCC_MAPPING.get("25000", (None, None))
    assert hcc == "HCC19"
    assert "Diabetes" in desc


def test_map_icd_to_hcc_basic(spark):
    """Test that a known ICD code maps correctly through the Spark pipeline."""
    from pyspark.sql.types import DateType
    from datetime import date

    schema = StructType([
        StructField("DESYNPUF_ID",     StringType(), False),
        StructField("CLM_ID",          StringType(), False),
        StructField("claim_from_date", DateType(),   True),
        StructField("ICD9_DGNS_CD_1",  StringType(), True),
        StructField("ICD9_DGNS_CD_2",  StringType(), True),
    ])

    data = [("BENE001", "CLM001", date(2008, 3, 15), "25000", None)]
    df = spark.createDataFrame(data, schema)

    result = map_icd_to_hcc(spark, df)
    mapped = result.filter("hcc_category IS NOT NULL").collect()

    assert len(mapped) == 1
    assert mapped[0]["hcc_category"] == "HCC19"
    assert mapped[0]["raf_weight"] == pytest.approx(0.118, rel=1e-3)


def test_map_icd_unknown_code(spark):
    """Unknown ICD codes should have null HCC category."""
    from pyspark.sql.types import DateType
    from datetime import date

    schema = StructType([
        StructField("DESYNPUF_ID",     StringType(), False),
        StructField("CLM_ID",          StringType(), False),
        StructField("claim_from_date", DateType(),   True),
        StructField("ICD9_DGNS_CD_1",  StringType(), True),
        StructField("ICD9_DGNS_CD_2",  StringType(), True),
    ])

    data = [("BENE002", "CLM002", date(2008, 6, 1), "99999", None)]
    df = spark.createDataFrame(data, schema)

    result = map_icd_to_hcc(spark, df)
    row = result.filter("icd_code = '99999'").collect()[0]

    assert row["hcc_category"] is None
    assert row["is_hcc_mapped"] == 0
