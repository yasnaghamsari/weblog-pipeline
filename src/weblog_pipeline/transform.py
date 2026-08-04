"""Row-level enrichment applied before writing the silver layer."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql.functions import dayofmonth, month, year


def add_date_parts(df: DataFrame) -> DataFrame:
    """Add year/month/day columns derived from ``timestamp``.

    These back the ``partitionBy("year", "month")`` write in the silver
    layer, so downstream consumers can prune partitions instead of
    scanning the whole dataset.
    """
    return (
        df.withColumn("year", year("timestamp"))
        .withColumn("month", month("timestamp"))
        .withColumn("day", dayofmonth("timestamp"))
    )
