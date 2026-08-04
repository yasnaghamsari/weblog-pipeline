"""End-to-end orchestration of the medallion (bronze/silver/gold) pipeline."""
from __future__ import annotations

import logging

from . import analytics, quality, transform
from .config import PipelineConfig
from .parsing import parse_raw_logs
from .spark_session import get_spark_session

logger = logging.getLogger(__name__)

CRITICAL_COLUMNS = ["ip", "timestamp", "method", "url", "status", "bytes"]


def run(config: PipelineConfig) -> None:
    spark = get_spark_session(
        app_name=config.spark.app_name,
        master=config.spark.master,
        shuffle_partitions=config.spark.shuffle_partitions,
    )
    spark.sparkContext.setLogLevel("WARN")

    logger.info("Reading raw logs from %s", config.paths.raw_log_path)
    raw_df = spark.read.text(config.paths.raw_log_path)

    parsed_df = parse_raw_logs(raw_df, config.parsing.timestamp_format)
    parsed_df = quality.filter_valid_methods(parsed_df, config.parsing.valid_http_methods)

    good_df, bad_df = quality.split_good_bad_records(parsed_df, CRITICAL_COLUMNS)

    total = parsed_df.count()
    good_count = good_df.count()
    bad_count = bad_df.count()
    quality.log_quality_summary(total, good_count, bad_count)

    if bad_count > 0:
        bad_df.write.mode("overwrite").parquet(config.paths.bad_records_path)
        logger.info("Quarantined %s bad records to %s", bad_count, config.paths.bad_records_path)

    enriched_df = transform.add_date_parts(good_df).cache()

    logger.info("Writing silver layer to %s", config.paths.silver_path)
    (
        enriched_df.repartition(config.output.repartition_silver)
        .write.mode("overwrite")
        .partitionBy("year", "month")
        .parquet(config.paths.silver_path)
    )

    logger.info("Computing gold-layer analytics tables")
    gold_tables = {
        "daily_requests": analytics.daily_requests(enriched_df),
        "status_summary": analytics.status_code_summary(enriched_df),
        "top_urls": analytics.top_urls(enriched_df),
        "top_ips": analytics.top_ips(enriched_df),
        "top_bandwidth_urls": analytics.top_bandwidth_urls(enriched_df),
    }

    for name, table_df in gold_tables.items():
        out_path = f"{config.paths.gold_path}/{name}"
        (
            table_df.repartition(config.output.repartition_gold)
            .write.mode("overwrite")
            .parquet(out_path)
        )
        logger.info("Wrote gold table '%s' to %s", name, out_path)

    enriched_df.unpersist()
    logger.info("Pipeline finished successfully.")
