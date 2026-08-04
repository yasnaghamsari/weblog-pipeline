"""Parsing utilities for raw NCSA/common-log-format web server access logs.

A sample raw line looks like:
    199.72.81.55 - - [01/Jul/1995:00:00:01 -0400] "GET /history/apollo/ HTTP/1.0" 200 6245

Design notes (vs. the original notebook):
  * One combined regex is evaluated per field instead of six independent
    regexes chained across separate withColumn calls -- fewer passes over
    the string and a single source of truth for the log format.
  * Types are cast explicitly right after extraction instead of being left
    as strings until a later, easy-to-forget cell.
  * Lines that don't match the pattern simply produce nulls (regexp_extract's
    normal behavior) rather than raising -- malformed rows are handled
    downstream by the data-quality step, not silently dropped here.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql.functions import regexp_extract, to_timestamp
from pyspark.sql.types import IntegerType

# Groups: 1=ip  2=timestamp  3=method  4=url  5=status  6=bytes
LOG_LINE_PATTERN = r'^(\S+) \S+ \S+ \[(.*?)\] "(\S+)\s+(\S+)[^"]*" (\d{3}) (\d+|-)'


def parse_raw_logs(raw_df: DataFrame, timestamp_format: str) -> DataFrame:
    """Parse a DataFrame of raw text lines (column ``value``) into typed columns.

    Returns a DataFrame with columns: ip, timestamp, method, url, status, bytes.
    """
    parsed = (
        raw_df.withColumn("ip", regexp_extract("value", LOG_LINE_PATTERN, 1))
        .withColumn("timestamp_raw", regexp_extract("value", LOG_LINE_PATTERN, 2))
        .withColumn("method", regexp_extract("value", LOG_LINE_PATTERN, 3))
        .withColumn("url", regexp_extract("value", LOG_LINE_PATTERN, 4))
        .withColumn(
            "status",
            regexp_extract("value", LOG_LINE_PATTERN, 5).cast(IntegerType()),
        )
        .withColumn(
            "bytes",
            regexp_extract("value", LOG_LINE_PATTERN, 6).cast(IntegerType()),
        )
        .withColumn("timestamp", to_timestamp("timestamp_raw", timestamp_format))
        .drop("value", "timestamp_raw")
    )
    return parsed
