"""Centralized SparkSession construction."""
from __future__ import annotations

from pyspark.sql import SparkSession


def get_spark_session(app_name: str, master: str, shuffle_partitions: int) -> SparkSession:
    """Build (or fetch) a SparkSession with sensible local defaults.

    Centralizing this avoids the original notebook's pattern of creating
    a new/duplicate SparkSession in more than one cell.
    """
    return (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.sql.shuffle.partitions", shuffle_partitions)
        .getOrCreate()
    )
