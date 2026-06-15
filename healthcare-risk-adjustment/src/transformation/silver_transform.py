"""
silver_transform.py
Bronze → Silver transformation.
- Normalises ICD-9 diagnosis codes
- Maps ICD codes to HCC categories (CMS-22 model)
- Deduplicates beneficiary records
- Enriches with demographic features
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, IntegerType
import yaml
from loguru import logger
from src.utils.spark_session import get_spark_session


# ── Simplified HCC Mapping (CMS-22 Model subset) ──────────────────────────────
# In production, load the full CMS crosswalk file from S3.
# This subset covers the most common chronic conditions in SynPUF.

HCC_MAPPING = {
    # Diabetes
    "25000": ("HCC19", "Diabetes without Complication"),
    "25001": ("HCC18", "Diabetes with Acute Complication"),
    "25002": ("HCC18", "Diabetes with Acute Complication"),
    "25060": ("HCC18", "Diabetes with Chronic Complication"),
    # CHF
    "4280":  ("HCC85", "Congestive Heart Failure"),
    "4281":  ("HCC85", "Congestive Heart Failure"),
    # CKD
    "5851":  ("HCC136", "Chronic Kidney Disease, Stage 1"),
    "5852":  ("HCC136", "Chronic Kidney Disease, Stage 2"),
    "5853":  ("HCC137", "Chronic Kidney Disease, Stage 3"),
    "5854":  ("HCC138", "Chronic Kidney Disease, Stage 4"),
    "5855":  ("HCC139", "Chronic Kidney Disease, Stage 5"),
    # COPD
    "4910":  ("HCC111", "COPD"),
    "4911":  ("HCC111", "COPD"),
    "49120": ("HCC111", "COPD"),
    # Cancer
    "1629":  ("HCC12", "Lung Cancer"),
    "1749":  ("HCC12", "Breast Cancer"),
    "1530":  ("HCC12", "Colorectal Cancer"),
    # Stroke
    "43301": ("HCC100", "Ischemic Stroke"),
    "43311": ("HCC100", "Ischemic Stroke"),
    # Alzheimer's
    "3310":  ("HCC51", "Dementia with Major Complications"),
    # Depression
    "2960":  ("HCC59", "Major Depressive Disorder"),
    "29620": ("HCC59", "Major Depressive Disorder"),
}

# HCC to RAF (Risk Adjustment Factor) weights — CMS-22 Community model
HCC_RAF_WEIGHTS = {
    "HCC19": 0.118,
    "HCC18": 0.302,
    "HCC85": 0.331,
    "HCC136": 0.069,
    "HCC137": 0.118,
    "HCC138": 0.289,
    "HCC139": 0.418,
    "HCC111": 0.335,
    "HCC12":  0.674,
    "HCC100": 0.350,
    "HCC51":  0.346,
    "HCC59":  0.309,
}


def map_icd_to_hcc(spark: SparkSession, claims_df: DataFrame) -> DataFrame:
    """
    Unpivots ICD diagnosis columns, maps each code to an HCC category,
    and returns one row per (beneficiary, HCC) pair.
    """
    # Stack all ICD diagnosis columns into a single column
    icd_cols = [c for c in claims_df.columns if c.startswith("ICD9_DGNS_CD_")]
    stack_expr = f"stack({len(icd_cols)}, " + ", ".join(
        [f"'{c}', {c}" for c in icd_cols]
    ) + ") as (icd_col, icd_code)"

    long_df = claims_df.select(
        "DESYNPUF_ID", "CLM_ID", "claim_from_date",
        F.expr(stack_expr)
    ).filter(F.col("icd_code").isNotNull())

    # Broadcast HCC mapping as a lookup
    hcc_map_df = spark.createDataFrame(
        [(k, v[0], v[1]) for k, v in HCC_MAPPING.items()],
        ["icd_code", "hcc_category", "hcc_description"]
    )

    raf_map_df = spark.createDataFrame(
        [(k, v) for k, v in HCC_RAF_WEIGHTS.items()],
        ["hcc_category", "raf_weight"]
    )

    mapped = (
        long_df
        .join(F.broadcast(hcc_map_df), on="icd_code", how="left")
        .join(F.broadcast(raf_map_df), on="hcc_category", how="left")
        .withColumn("is_hcc_mapped", F.col("hcc_category").isNotNull().cast("integer"))
    )

    return mapped


def build_silver_beneficiary(spark: SparkSession, bronze_path: str, silver_path: str) -> None:
    """
    Deduplicates beneficiary records and adds derived demographic features.
    """
    logger.info("Building Silver beneficiary table...")

    df = spark.read.format("delta").load(bronze_path)

    # Dedup: keep latest record per beneficiary
    window = (
        F.Window()
        .partitionBy("DESYNPUF_ID")
        .orderBy(F.col("ingestion_timestamp").desc())
    )

    silver = (
        df
        .withColumn("row_num", F.row_number().over(window))
        .filter(F.col("row_num") == 1)
        .drop("row_num")
        .withColumn("age_band", _age_band_udf(F.col("birth_date")))
        .withColumn("gender", F.when(F.col("BENE_SEX_IDENT_CD") == 1, "Male")
                                .when(F.col("BENE_SEX_IDENT_CD") == 2, "Female")
                                .otherwise("Unknown"))
        .withColumn("chronic_condition_count",
            F.col("SP_ALZHDMTA") + F.col("SP_CHF") + F.col("SP_CHRNKIDN") +
            F.col("SP_CNCR") + F.col("SP_COPD") + F.col("SP_DEPRESSN") +
            F.col("SP_DIABETES") + F.col("SP_ISCHMCHT") + F.col("SP_OSTEOPRS") +
            F.col("SP_RA_OA") + F.col("SP_STRKETIA")
        )
        .withColumn("silver_processed_at", F.current_timestamp())
    )

    silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(silver_path)
    logger.info(f"✅ Silver beneficiary written → {silver_path} | Rows: {silver.count():,}")


def build_silver_claims(spark: SparkSession, bronze_path: str, silver_path: str) -> None:
    """
    Maps ICD codes to HCC categories and writes Silver claims table.
    """
    logger.info("Building Silver claims table with HCC mapping...")

    claims_df = spark.read.format("delta").load(bronze_path)
    mapped = map_icd_to_hcc(spark, claims_df)

    mapped = mapped.withColumn("silver_processed_at", F.current_timestamp())
    mapped.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .partitionBy("claim_from_date").save(silver_path)

    total = mapped.count()
    hcc_mapped = mapped.filter("is_hcc_mapped = 1").count()
    logger.info(f"✅ Silver claims written → {silver_path}")
    logger.info(f"   Total diagnosis records: {total:,} | HCC-mapped: {hcc_mapped:,} ({hcc_mapped/total*100:.1f}%)")


@F.udf(StringType())
def _age_band_udf(birth_date):
    """Categorise beneficiary into CMS age bands."""
    if birth_date is None:
        return "Unknown"
    from datetime import date
    age = (date(2008, 12, 31) - birth_date).days // 365
    if age < 65:   return "<65"
    if age < 70:   return "65-69"
    if age < 75:   return "70-74"
    if age < 80:   return "75-79"
    if age < 85:   return "80-84"
    return "85+"


# ── Main ───────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    with open("configs/pipeline_config.yaml") as f:
        config = yaml.safe_load(f)

    spark = get_spark_session("Silver-Healthcare-Pipeline")
    base = config["databricks"]["delta_base_path"]

    logger.info("=== Silver Layer: Bronze → Enriched Delta Tables ===")

    build_silver_beneficiary(
        spark,
        bronze_path=f"{base}bronze/beneficiary",
        silver_path=f"{base}silver/beneficiary"
    )

    build_silver_claims(
        spark,
        bronze_path=f"{base}bronze/inpatient_claims",
        silver_path=f"{base}silver/inpatient_claims_hcc"
    )

    logger.info("=== Silver Layer Complete ✅ ===")
    spark.stop()
