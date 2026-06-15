"""
gold_aggregation.py
Silver → Gold transformation.
- Aggregates HCC risk scores into RAF scores per beneficiary
- Builds population cohort summaries
- Flags high-risk patients
- Writes analytics-ready Gold Delta tables
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import yaml
from loguru import logger
from src.utils.spark_session import get_spark_session


# Demographic base RAF factors (CMS-22 Community, non-Medicaid, aged)
DEMOGRAPHIC_RAF = {
    ("Male",   "65-69"): 0.401,
    ("Male",   "70-74"): 0.473,
    ("Male",   "75-79"): 0.548,
    ("Male",   "80-84"): 0.629,
    ("Male",   "85+"):   0.738,
    ("Female", "65-69"): 0.350,
    ("Female", "70-74"): 0.413,
    ("Female", "75-79"): 0.488,
    ("Female", "80-84"): 0.562,
    ("Female", "85+"):   0.652,
}


def compute_raf_scores(
    spark: SparkSession,
    silver_claims_path: str,
    silver_bene_path: str,
    gold_output_path: str,
    anomaly_threshold: float = 2.5,
) -> None:
    """
    Aggregates HCC weights per beneficiary to compute total RAF score.
    Joins with demographics for the final risk-adjusted score.
    """
    logger.info("Computing RAF scores per beneficiary...")

    claims = spark.read.format("delta").load(silver_claims_path)
    bene   = spark.read.format("delta").load(silver_bene_path)

    # Sum distinct HCC weights per beneficiary (each HCC counted once)
    hcc_per_bene = (
        claims
        .filter(F.col("hcc_category").isNotNull())
        .groupBy("DESYNPUF_ID", "hcc_category", "raf_weight")
        .agg(F.count("*").alias("claim_count"))
        .groupBy("DESYNPUF_ID")
        .agg(
            F.sum("raf_weight").alias("disease_raf"),
            F.countDistinct("hcc_category").alias("distinct_hcc_count"),
            F.collect_list("hcc_category").alias("hcc_categories")
        )
    )

    # Join with demographics
    demo_raf_df = spark.createDataFrame(
        [(*k, v) for k, v in DEMOGRAPHIC_RAF.items()],
        ["gender", "age_band", "demographic_raf"]
    )

    raf = (
        bene.select("DESYNPUF_ID", "gender", "age_band", "chronic_condition_count", "is_deceased")
        .join(hcc_per_bene, on="DESYNPUF_ID", how="left")
        .join(F.broadcast(demo_raf_df), on=["gender", "age_band"], how="left")
        .withColumn("disease_raf",      F.coalesce("disease_raf", F.lit(0.0)))
        .withColumn("demographic_raf",  F.coalesce("demographic_raf", F.lit(0.35)))
        .withColumn("total_raf_score",  F.round(F.col("demographic_raf") + F.col("disease_raf"), 4))
        .withColumn("risk_tier",
            F.when(F.col("total_raf_score") >= anomaly_threshold, "Very High")
            .when(F.col("total_raf_score") >= 1.5, "High")
            .when(F.col("total_raf_score") >= 0.9, "Medium")
            .otherwise("Low")
        )
        .withColumn("is_high_risk", (F.col("total_raf_score") >= anomaly_threshold).cast("integer"))
        .withColumn("gold_processed_at", F.current_timestamp())
    )

    raf.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(gold_output_path)

    # Summary stats
    stats = raf.agg(
        F.count("*").alias("total_beneficiaries"),
        F.round(F.avg("total_raf_score"), 4).alias("avg_raf"),
        F.round(F.max("total_raf_score"), 4).alias("max_raf"),
        F.sum("is_high_risk").alias("high_risk_count"),
    ).collect()[0]

    logger.info(f"✅ Gold RAF scores written → {gold_output_path}")
    logger.info(f"   Beneficiaries: {stats['total_beneficiaries']:,}")
    logger.info(f"   Average RAF:   {stats['avg_raf']}")
    logger.info(f"   Max RAF:       {stats['max_raf']}")
    logger.info(f"   High-risk (RAF ≥ {anomaly_threshold}): {stats['high_risk_count']:,}")


def build_cohort_summary(
    spark: SparkSession,
    gold_raf_path: str,
    cohort_output_path: str
) -> None:
    """
    Builds population cohort summary aggregated by risk tier, gender, and age band.
    Used as the primary Power BI data source.
    """
    logger.info("Building cohort summary table...")

    raf = spark.read.format("delta").load(gold_raf_path)

    cohort = (
        raf
        .groupBy("risk_tier", "gender", "age_band")
        .agg(
            F.count("*").alias("beneficiary_count"),
            F.round(F.avg("total_raf_score"), 4).alias("avg_raf_score"),
            F.round(F.avg("distinct_hcc_count"), 2).alias("avg_hcc_count"),
            F.round(F.avg("chronic_condition_count"), 2).alias("avg_chronic_conditions"),
            F.sum("is_high_risk").alias("high_risk_count"),
        )
        .withColumn("pct_high_risk",
            F.round(F.col("high_risk_count") / F.col("beneficiary_count") * 100, 2))
        .withColumn("gold_processed_at", F.current_timestamp())
        .orderBy("risk_tier", "gender", "age_band")
    )

    cohort.write.format("delta").mode("overwrite").save(cohort_output_path)
    logger.info(f"✅ Cohort summary written → {cohort_output_path} | Rows: {cohort.count():,}")


# ── Main ───────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    with open("configs/pipeline_config.yaml") as f:
        config = yaml.safe_load(f)

    spark = get_spark_session("Gold-Healthcare-Pipeline")
    base = config["databricks"]["delta_base_path"]
    threshold = config["pipeline"]["anomaly_threshold"]

    logger.info("=== Gold Layer: Risk Score Aggregation ===")

    compute_raf_scores(
        spark,
        silver_claims_path=f"{base}silver/inpatient_claims_hcc",
        silver_bene_path=f"{base}silver/beneficiary",
        gold_output_path=f"{base}gold/beneficiary_raf_scores",
        anomaly_threshold=threshold,
    )

    build_cohort_summary(
        spark,
        gold_raf_path=f"{base}gold/beneficiary_raf_scores",
        cohort_output_path=f"{base}gold/cohort_summary",
    )

    logger.info("=== Gold Layer Complete ✅ ===")
    spark.stop()
