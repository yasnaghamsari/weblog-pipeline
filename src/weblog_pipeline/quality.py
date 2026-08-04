"""Data-quality checks applied between the bronze and silver layers.

Two independent checks, kept separate so each is unit-testable on its own:
  1. filter_valid_methods -- drop rows whose HTTP method isn't one Spark/HTTP
     actually recognizes (guards against garbage matches from the regex).
  2. split_good_bad_records -- quarantine any row that is still null in a
     critical column after parsing, instead of silently dropping it.
"""
from __future__ import annotations

import logging
from functools import reduce
from operator import or_
from typing import Sequence, Tuple

from pyspark.sql import DataFrame
from pyspark.sql.functions import col

logger = logging.getLogger(__name__)


def filter_valid_methods(df: DataFrame, valid_methods: Sequence[str]) -> DataFrame:
    """Keep only rows whose ``method`` is a recognized HTTP verb."""
    return df.filter(col("method").isin(list(valid_methods)))


def split_good_bad_records(
    df: DataFrame, critical_columns: Sequence[str]
) -> Tuple[DataFrame, DataFrame]:
    """Split a DataFrame into (good, bad) based on nulls in critical columns.

    A row is "bad" if ANY of the critical columns is null -- this can happen
    when a raw line doesn't match the parsing regex, or a numeric/timestamp
    cast fails.
    """
    null_condition = reduce(or_, [col(c).isNull() for c in critical_columns])
    good_df = df.filter(~null_condition)
    bad_df = df.filter(null_condition)
    return good_df, bad_df


def log_quality_summary(total: int, good: int, bad: int) -> None:
    bad_rate = (bad / total) if total else 0.0
    logger.info(
        "data quality summary: total=%s good=%s bad=%s bad_rate=%.4f",
        total,
        good,
        bad,
        bad_rate,
    )
