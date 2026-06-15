"""
spark_session.py
Centralised Spark session factory with Delta Lake support.
"""

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
import yaml
import os


def get_spark_session(app_name: str = "HealthcareRiskAdjustment") -> SparkSession:
    """
    Creates and returns a Spark session configured for Delta Lake.
    Works both locally (for testing) and on Databricks.
    """
    # On Databricks, SparkSession is already available
    if _is_databricks():
        from pyspark.sql import SparkSession as _S
        return _S.builder.getOrCreate()

    builder = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "4g")
    )

    return configure_spark_with_delta_pip(builder).getOrCreate()


def _is_databricks() -> bool:
    """Detect if running inside a Databricks cluster."""
    return "DATABRICKS_RUNTIME_VERSION" in os.environ
