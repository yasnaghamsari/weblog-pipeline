"""CLI entrypoint.

Usage:
    python main.py --config config/config.yaml
"""
from __future__ import annotations

import argparse
import logging

from weblog_pipeline.config import PipelineConfig
from weblog_pipeline.pipeline import run


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Web server access log analysis pipeline")
    parser.add_argument(
        "--config", default="config/config.yaml", help="Path to the YAML config file"
    )
    parser.add_argument("--log-level", default="INFO")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    logging.basicConfig(
        level=args.log_level,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )
    config = PipelineConfig.from_yaml(args.config)
    run(config)


if __name__ == "__main__":
    main()
