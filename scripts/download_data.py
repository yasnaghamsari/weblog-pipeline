"""Download the source dataset from Kaggle into data/raw/.

Credentials are read from the KAGGLE_USERNAME / KAGGLE_KEY environment
variables (the Kaggle CLI's standard mechanism) -- never hard-code an
API token in source code. Copy .env.example to .env, fill in your own
Kaggle credentials, then `export $(cat .env | xargs)` (or use a tool
like python-dotenv / direnv) before running this script.
"""
from __future__ import annotations

import os
import subprocess
import zipfile
from pathlib import Path

DATASET = "eliasdabbas/web-server-access-logs"
RAW_DIR = Path("data/raw")


def main() -> None:
    if not (os.environ.get("KAGGLE_USERNAME") and os.environ.get("KAGGLE_KEY")):
        raise SystemExit(
            "KAGGLE_USERNAME / KAGGLE_KEY are not set.\n"
            "Copy .env.example to .env, fill in your Kaggle API credentials, "
            "export them, and re-run this script."
        )

    RAW_DIR.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        ["kaggle", "datasets", "download", "-d", DATASET, "-p", str(RAW_DIR)],
        check=True,
    )

    zip_path = RAW_DIR / f"{DATASET.split('/')[-1]}.zip"
    with zipfile.ZipFile(zip_path) as zf:
        zf.extractall(RAW_DIR)

    print(f"Dataset extracted to {RAW_DIR}/")


if __name__ == "__main__":
    main()
