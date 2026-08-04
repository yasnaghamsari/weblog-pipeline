# Web Server Log Analytics Pipeline (PySpark)

A small, self-contained PySpark data pipeline that parses raw NCSA-format
web server access logs, cleans and validates them, and produces a set of
analytics-ready aggregate tables using a **bronze → silver → gold**
(medallion) layout.

Dataset: [Web Server Access Logs](https://www.kaggle.com/datasets/eliasdabbas/web-server-access-logs) (Kaggle).

## Architecture

```
data/raw/access.log
        │
        ▼
 ┌─────────────┐   regex parsing +      ┌───────────────────┐
 │   Ingest    │   explicit schema      │   Parse & Type     │
 │ (read.text) │ ─────────────────────► │  (parsing.py)      │
 └─────────────┘                        └─────────┬──────────┘
                                                    ▼
                                       ┌────────────────────────┐
                                       │  Data Quality           │
                                       │  - valid HTTP methods   │
                                       │  - null-critical-column │
                                       │    quarantine split     │
                                       │  (quality.py)           │
                                       └───────────┬─────────────┘
                              bad rows ◄───────────┤ good rows
                                  │                 ▼
                    data/quarantine/    ┌──────────────────────┐
                    bad_records/        │  Enrich (year/month/  │
                                        │  day) + partition      │
                                        │  (transform.py)        │
                                        └───────────┬────────────┘
                                                     ▼
                                     data/silver/web_logs_partitioned/
                                     (partitioned by year, month)
                                                     │
                                                     ▼
                                        ┌────────────────────────┐
                                        │  Gold analytics tables  │
                                        │  (analytics.py)         │
                                        └────────────┬─────────────┘
                                                      ▼
                data/gold/analytics/{daily_requests, status_summary,
                                      top_urls, top_ips, top_bandwidth_urls}
```

## Tech stack

- **PySpark 3.5** — batch ETL and aggregation
- **Parquet** — columnar storage for silver/gold layers, partitioned by `year`/`month`
- **PyYAML** — externalized pipeline configuration
- **pytest** — unit tests against an in-memory local Spark session

## Project structure

```
weblog-pipeline/
├── config/
│   └── config.yaml            # paths, Spark settings, parsing rules
├── src/weblog_pipeline/
│   ├── config.py               # typed config loader (dataclasses)
│   ├── spark_session.py        # single SparkSession factory
│   ├── parsing.py              # regex-based log line parsing
│   ├── quality.py               # HTTP-method filter + null quarantine
│   ├── transform.py            # date-part enrichment for partitioning
│   ├── analytics.py            # gold-layer aggregate tables
│   └── pipeline.py             # orchestrates bronze → silver → gold
├── scripts/
│   └── download_data.py        # pulls the dataset from Kaggle
├── tests/
│   ├── conftest.py             # shared local SparkSession fixture
│   ├── test_parsing.py
│   └── test_quality.py
├── main.py                     # CLI entrypoint
├── requirements.txt
└── config/config.yaml
```

## Setup

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

### Get the data

```bash
cp .env.example .env        # fill in your Kaggle credentials
export $(cat .env | xargs)
python scripts/download_data.py
```

This downloads and extracts the dataset into `data/raw/`. Credentials are
read from environment variables — nothing is hard-coded in source control.

### Run the pipeline

```bash
python main.py --config config/config.yaml
```

This will:
1. Read `data/raw/access.log`
2. Parse and type each line
3. Filter to valid HTTP methods and quarantine rows with missing critical fields
4. Write the cleaned, enriched data to `data/silver/web_logs_partitioned/` (partitioned by year/month)
5. Compute and write five gold-layer analytics tables to `data/gold/analytics/`

### Run the tests

```bash
pytest
```

Tests spin up a local `local[2]` SparkSession and exercise the parsing and
data-quality logic against small in-memory DataFrames — no dataset download
required.

## Data quality approach

Every row that fails to parse cleanly (unmatched regex, bad timestamp, bad
integer cast) ends up with a null in one of the critical columns
(`ip`, `timestamp`, `method`, `url`, `status`, `bytes`). Those rows are
split off and written to `data/quarantine/bad_records/` instead of being
silently dropped, and a quality summary (`total` / `good` / `bad` /
`bad_rate`) is logged on every run — so a spike in malformed input is
visible instead of quietly shrinking the dataset.

## What changed from the original notebook prototype

This project started as an exploratory Jupyter notebook. Turning it into
this repo involved:

- **Removed a hard-coded Kaggle API token** from source and replaced it with
  environment-variable-based credentials.
- **Consolidated six separate `regexp_extract` passes** (one per field) into
  a single combined regex evaluated once per column, with an explicit schema
  applied at parse time instead of inferred later.
- **Extracted repeated, duplicated cells** (the log-format regex, the null
  handling logic, the daily-aggregation logic) into tested, reusable
  functions.
- **Made HTTP-method filtering and null-quarantine independent, testable
  steps** instead of inline notebook logic with no test coverage.
- **Externalized all paths and settings into `config/config.yaml`** instead
  of hard-coded strings throughout the notebook.
- **Added a proper CLI entrypoint and logging** in place of `print()`
  statements, so the pipeline can be scheduled or run non-interactively.

## Possible extensions

- Orchestrate with Airflow or Dagster instead of a single CLI run
- Add Great Expectations / dq checks as a dedicated validation layer
- Containerize with Docker for reproducible execution
- Swap local `data/` paths for S3/GCS/ADLS paths via config
