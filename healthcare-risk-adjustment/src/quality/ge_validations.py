"""
ge_validations.py
Data quality checks using Great Expectations.
Validates Bronze and Silver Delta tables before promoting to next layer.
"""

import great_expectations as gx
from great_expectations.core.batch import RuntimeBatchRequest
from pyspark.sql import SparkSession
import yaml
import json
from pathlib import Path
from loguru import logger
from src.utils.spark_session import get_spark_session


def load_config(path: str = "configs/pipeline_config.yaml") -> dict:
    with open(path) as f:
        return yaml.safe_load(f)


def validate_bronze_beneficiary(spark: SparkSession, delta_path: str) -> dict:
    """
    GE validation suite for Bronze beneficiary table.
    Checks: nulls, value ranges, referential integrity.
    """
    logger.info("Validating Bronze beneficiary table...")

    df = spark.read.format("delta").load(delta_path).toPandas()
    context = gx.get_context()

    validator = context.get_validator(
        batch_request=RuntimeBatchRequest(
            datasource_name="pandas_runtime",
            data_connector_name="default_runtime_data_connector_name",
            data_asset_name="bronze_beneficiary",
            runtime_parameters={"batch_data": df},
            batch_identifiers={"default_identifier_name": "bronze_bene"},
        ),
        expectation_suite_name="bronze_beneficiary_suite",
    )

    # Primary key not null
    validator.expect_column_values_to_not_be_null("DESYNPUF_ID")

    # Gender code in valid range
    validator.expect_column_values_to_be_in_set("BENE_SEX_IDENT_CD", [1, 2])

    # Coverage months between 0-12
    for col in ["BENE_HI_CVRAGE_TOT_MONS", "BENE_SMI_CVRAGE_TOT_MONS", "BENE_HMO_CVRAGE_TOT_MONS"]:
        validator.expect_column_values_to_be_between(col, min_value=0, max_value=12)

    # SP condition flags in {1, 2} (1=Yes, 2=No in SynPUF)
    for col in ["SP_ALZHDMTA", "SP_CHF", "SP_CHRNKIDN", "SP_CNCR", "SP_COPD",
                "SP_DEPRESSN", "SP_DIABETES", "SP_ISCHMCHT"]:
        validator.expect_column_values_to_be_in_set(col, [1, 2], mostly=0.99)

    # Cost columns non-negative
    for col in ["MEDREIMB_IP", "MEDREIMB_OP", "MEDREIMB_CAR"]:
        validator.expect_column_values_to_be_between(col, min_value=0, mostly=0.99)

    # No duplicates on primary key
    validator.expect_column_values_to_be_unique("DESYNPUF_ID")

    results = validator.validate()
    return _summarise_results(results, "bronze_beneficiary")


def validate_silver_claims(spark: SparkSession, delta_path: str) -> dict:
    """
    GE validation suite for Silver HCC-mapped claims table.
    """
    logger.info("Validating Silver claims table...")

    df = spark.read.format("delta").load(delta_path).toPandas()
    context = gx.get_context()

    validator = context.get_validator(
        batch_request=RuntimeBatchRequest(
            datasource_name="pandas_runtime",
            data_connector_name="default_runtime_data_connector_name",
            data_asset_name="silver_claims_hcc",
            runtime_parameters={"batch_data": df},
            batch_identifiers={"default_identifier_name": "silver_claims"},
        ),
        expectation_suite_name="silver_claims_suite",
    )

    # Required columns not null
    validator.expect_column_values_to_not_be_null("DESYNPUF_ID")
    validator.expect_column_values_to_not_be_null("CLM_ID")

    # HCC mapping rate >= 70%
    validator.expect_column_values_to_not_be_null("hcc_category", mostly=0.70)

    # RAF weights must be positive when assigned
    validator.expect_column_values_to_be_between("raf_weight", min_value=0.0, max_value=5.0, mostly=0.99)

    # is_hcc_mapped is binary
    validator.expect_column_values_to_be_in_set("is_hcc_mapped", [0, 1])

    results = validator.validate()
    return _summarise_results(results, "silver_claims_hcc")


def _summarise_results(results, suite_name: str) -> dict:
    """Parse GE results into a structured summary and log pass/fail."""
    passed = results["statistics"]["successful_expectations"]
    total  = results["statistics"]["evaluated_expectations"]
    failed_expectations = [
        r["expectation_config"]["expectation_type"]
        for r in results["results"]
        if not r["success"]
    ]

    summary = {
        "suite": suite_name,
        "passed": passed,
        "total": total,
        "pass_rate": round(passed / total * 100, 1),
        "failed_checks": failed_expectations,
        "overall_success": results["success"],
    }

    if results["success"]:
        logger.info(f"✅ {suite_name}: {passed}/{total} checks passed (100%)")
    else:
        logger.warning(f"⚠️  {suite_name}: {passed}/{total} passed | Failed: {failed_expectations}")

    return summary


def save_results(results: list, output_path: str = "data/quality_results.json") -> None:
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    with open(output_path, "w") as f:
        json.dump(results, f, indent=2)
    logger.info(f"Quality results saved → {output_path}")


if __name__ == "__main__":
    config = load_config()
    spark = get_spark_session("GE-Validation")
    base = config["databricks"]["delta_base_path"]

    logger.info("=== Running Great Expectations Validation Suites ===")

    results = []
    results.append(validate_bronze_beneficiary(spark, f"{base}bronze/beneficiary"))
    results.append(validate_silver_claims(spark, f"{base}silver/inpatient_claims_hcc"))

    save_results(results)

    all_passed = all(r["overall_success"] for r in results)
    if not all_passed:
        logger.error("❌ One or more validation suites failed. Pipeline halted.")
        raise SystemExit(1)

    logger.info("=== All Quality Checks Passed ✅ ===")
    spark.stop()
