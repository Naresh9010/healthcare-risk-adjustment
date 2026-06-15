"""
bronze_transform.py
Ingests raw SynPUF CSV files from S3 into Bronze Delta Lake tables.
Applies schema enforcement, type casting, and partitioning.
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DateType, DoubleType
)
import yaml
from loguru import logger
from src.utils.spark_session import get_spark_session


# ── Schema Definitions ────────────────────────────────────────────────────────

BENEFICIARY_SCHEMA = StructType([
    StructField("DESYNPUF_ID",         StringType(),  False),
    StructField("BENE_BIRTH_DT",       StringType(),  True),
    StructField("BENE_DEATH_DT",       StringType(),  True),
    StructField("BENE_SEX_IDENT_CD",   IntegerType(), True),
    StructField("BENE_RACE_CD",        IntegerType(), True),
    StructField("BENE_ESRD_IND",       StringType(),  True),
    StructField("SP_STATE_CODE",        IntegerType(), True),
    StructField("BENE_COUNTY_CD",      IntegerType(), True),
    StructField("BENE_HI_CVRAGE_TOT_MONS",  IntegerType(), True),
    StructField("BENE_SMI_CVRAGE_TOT_MONS", IntegerType(), True),
    StructField("BENE_HMO_CVRAGE_TOT_MONS", IntegerType(), True),
    StructField("PLAN_CVRG_MOS_NUM",   IntegerType(), True),
    StructField("SP_ALZHDMTA",         IntegerType(), True),
    StructField("SP_CHF",              IntegerType(), True),
    StructField("SP_CHRNKIDN",         IntegerType(), True),
    StructField("SP_CNCR",             IntegerType(), True),
    StructField("SP_COPD",             IntegerType(), True),
    StructField("SP_DEPRESSN",         IntegerType(), True),
    StructField("SP_DIABETES",         IntegerType(), True),
    StructField("SP_ISCHMCHT",         IntegerType(), True),
    StructField("SP_OSTEOPRS",         IntegerType(), True),
    StructField("SP_RA_OA",            IntegerType(), True),
    StructField("SP_STRKETIA",         IntegerType(), True),
    StructField("MEDREIMB_IP",         DoubleType(),  True),
    StructField("BENRES_IP",           DoubleType(),  True),
    StructField("PPPYMT_IP",           DoubleType(),  True),
    StructField("MEDREIMB_OP",         DoubleType(),  True),
    StructField("BENRES_OP",           DoubleType(),  True),
    StructField("PPPYMT_OP",           DoubleType(),  True),
    StructField("MEDREIMB_CAR",        DoubleType(),  True),
    StructField("BENRES_CAR",          DoubleType(),  True),
    StructField("PPPYMT_CAR",          DoubleType(),  True),
])

INPATIENT_SCHEMA = StructType([
    StructField("DESYNPUF_ID",         StringType(),  False),
    StructField("CLM_ID",              StringType(),  False),
    StructField("SEGMENT",             IntegerType(), True),
    StructField("CLM_FROM_DT",         StringType(),  True),
    StructField("CLM_THRU_DT",         StringType(),  True),
    StructField("PRVDR_NUM",           StringType(),  True),
    StructField("CLM_PMT_AMT",         DoubleType(),  True),
    StructField("NCH_PRMRY_PYR_CLM_PD_AMT", DoubleType(), True),
    StructField("AT_PHYSN_NPI",        StringType(),  True),
    StructField("OP_PHYSN_NPI",        StringType(),  True),
    StructField("ICD9_DGNS_CD_1",      StringType(),  True),
    StructField("ICD9_DGNS_CD_2",      StringType(),  True),
    StructField("ICD9_DGNS_CD_3",      StringType(),  True),
    StructField("ICD9_DGNS_CD_4",      StringType(),  True),
    StructField("ICD9_DGNS_CD_5",      StringType(),  True),
    StructField("ICD9_PRCDR_CD_1",     StringType(),  True),
    StructField("ICD9_PRCDR_CD_2",     StringType(),  True),
    StructField("CLM_DRG_CD",          StringType(),  True),
    StructField("NCH_BENE_DSCHRG_DT",  StringType(),  True),
])


# ── Bronze Transform Functions ─────────────────────────────────────────────────

def ingest_beneficiary(spark: SparkSession, s3_path: str, delta_output: str) -> None:
    """Read beneficiary CSV from S3, enforce schema, write Bronze Delta table."""
    logger.info(f"Reading beneficiary data from: {s3_path}")

    df = (
        spark.read
        .option("header", True)
        .schema(BENEFICIARY_SCHEMA)
        .csv(s3_path)
    )

    df = (
        df
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("source_file", F.lit(s3_path))
        .withColumn("birth_date", F.to_date(F.col("BENE_BIRTH_DT"), "yyyyMMdd"))
        .withColumn("death_date", F.to_date(F.col("BENE_DEATH_DT"), "yyyyMMdd"))
        .withColumn("is_deceased", F.col("death_date").isNotNull().cast("integer"))
    )

    _write_delta(df, delta_output, partition_cols=["SP_STATE_CODE"])
    logger.info(f"✅ Bronze beneficiary written → {delta_output} | Rows: {df.count():,}")


def ingest_inpatient_claims(spark: SparkSession, s3_path: str, delta_output: str) -> None:
    """Read inpatient claims CSV from S3, enforce schema, write Bronze Delta table."""
    logger.info(f"Reading inpatient claims from: {s3_path}")

    df = (
        spark.read
        .option("header", True)
        .schema(INPATIENT_SCHEMA)
        .csv(s3_path)
    )

    df = (
        df
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("claim_from_date", F.to_date(F.col("CLM_FROM_DT"), "yyyyMMdd"))
        .withColumn("claim_thru_date", F.to_date(F.col("CLM_THRU_DT"), "yyyyMMdd"))
        .withColumn("claim_year",  F.year("claim_from_date"))
        .withColumn("claim_month", F.month("claim_from_date"))
    )

    _write_delta(df, delta_output, partition_cols=["claim_year", "claim_month"])
    logger.info(f"✅ Bronze inpatient written → {delta_output} | Rows: {df.count():,}")


def _write_delta(df: DataFrame, output_path: str, partition_cols: list = None) -> None:
    """Write DataFrame to Delta Lake with optional partitioning."""
    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.save(output_path)


# ── Main ───────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    with open("configs/pipeline_config.yaml") as f:
        config = yaml.safe_load(f)

    spark = get_spark_session("Bronze-Healthcare-Pipeline")
    bucket = config["aws"]["s3_bucket"]
    raw_prefix = config["aws"]["s3_prefix"]["raw"]
    bronze_path = config["databricks"]["delta_base_path"] + "bronze/"

    logger.info("=== Bronze Layer: Raw → Delta Lake ===")

    ingest_beneficiary(
        spark,
        s3_path=f"s3a://{bucket}/{raw_prefix}DE1_0_2008_Beneficiary_Summary_File_Sample_1.csv",
        delta_output=f"{bronze_path}beneficiary"
    )

    ingest_inpatient_claims(
        spark,
        s3_path=f"s3a://{bucket}/{raw_prefix}DE1_0_2008_to_2010_Inpatient_Claims_Sample_1.csv",
        delta_output=f"{bronze_path}inpatient_claims"
    )

    logger.info("=== Bronze Layer Complete ✅ ===")
    spark.stop()
