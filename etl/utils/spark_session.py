"""Create a local Spark session for ETL jobs."""

from __future__ import annotations

from pyspark.sql import SparkSession


def get_spark(app_name: str = "olist_etl") -> SparkSession:
    """Return a SparkSession configured for local development."""
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )
