"""Gold-layer analytics tables computed from the cleaned silver DataFrame.

Each function returns a small, business-ready aggregate rather than the
full log volume, which is what actually gets written to the gold layer.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql.functions import count, sum as spark_sum, to_date


def daily_requests(df: DataFrame) -> DataFrame:
    return (
        df.groupBy(to_date("timestamp").alias("date"))
        .agg(count("*").alias("total_requests"))
        .orderBy("date")
    )


def status_code_summary(df: DataFrame) -> DataFrame:
    return df.groupBy("status").count().orderBy("count", ascending=False)


def top_urls(df: DataFrame, n: int = 20) -> DataFrame:
    return df.groupBy("url").count().orderBy("count", ascending=False).limit(n)


def top_ips(df: DataFrame, n: int = 20) -> DataFrame:
    return df.groupBy("ip").count().orderBy("count", ascending=False).limit(n)


def top_bandwidth_urls(df: DataFrame, n: int = 20) -> DataFrame:
    return (
        df.groupBy("url")
        .agg(spark_sum("bytes").alias("total_bytes"))
        .orderBy("total_bytes", ascending=False)
        .limit(n)
    )
