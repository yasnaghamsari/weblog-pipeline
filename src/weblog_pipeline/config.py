"""Typed configuration objects loaded from config/config.yaml.

Keeping configuration in a YAML file (instead of hard-coded constants
scattered across notebook cells) makes it possible to point the same
pipeline code at different environments (local, staging, a bigger
sample of data, etc.) without touching any code.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import List, Union

import yaml


@dataclass(frozen=True)
class SparkConfig:
    app_name: str
    master: str
    shuffle_partitions: int


@dataclass(frozen=True)
class PathsConfig:
    raw_log_path: str
    bronze_path: str
    silver_path: str
    gold_path: str
    bad_records_path: str


@dataclass(frozen=True)
class ParsingConfig:
    timestamp_format: str
    valid_http_methods: List[str]


@dataclass(frozen=True)
class OutputConfig:
    repartition_silver: int
    repartition_gold: int


@dataclass(frozen=True)
class PipelineConfig:
    spark: SparkConfig
    paths: PathsConfig
    parsing: ParsingConfig
    output: OutputConfig

    @classmethod
    def from_yaml(cls, path: Union[str, Path]) -> "PipelineConfig":
        with open(path, "r", encoding="utf-8") as f:
            raw = yaml.safe_load(f)
        return cls(
            spark=SparkConfig(**raw["spark"]),
            paths=PathsConfig(**raw["paths"]),
            parsing=ParsingConfig(**raw["parsing"]),
            output=OutputConfig(**raw["output"]),
        )
