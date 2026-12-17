"""
sync_grafana.py
───────────────
Machine 1 (Data / Lakehouse)  |  Lightweight Parquet -> Machine 2 Serving API

Reads Silver OHLCV and Gold indicator Parquet files directly with PyArrow/Pandas
(no Spark JVM, saving ~600 MB RAM) and pushes batches via HTTP POST to Machine 2
(INGEST_API_URL) with X-API-Key authentication.
"""

import glob
import logging
import os
import time
from typing import Any, Dict, List

import pandas as pd
import pyarrow.parquet as pq
import requests

LAKE_PATH = os.getenv("LAKE_PATH", "./data")
INGEST_API_URL = os.getenv("INGEST_API_URL", "http://localhost:8000").rstrip("/")
INGEST_API_KEY = os.getenv("INGEST_API_KEY", "")
SYNC_INTERVAL_SEC = int(os.getenv("SYNC_INTERVAL_SEC", "30"))
BATCH_SIZE = int(os.getenv("SYNC_BATCH_SIZE", "500"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] sync-grafana - %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
logger = logging.getLogger("sync-grafana")


def read_hudi_parquet(table_path: str, columns: List[str]) -> pd.DataFrame:
    """Read Parquet data files from a Hudi table directory without Spark."""
    if not os.path.isdir(table_path):
        return pd.DataFrame(columns=columns)

    parquet_files = [
        p for p in glob.glob(os.path.join(table_path, "**", "*.parquet"), recursive=True)
        if ".hoodie" not in p
    ]
    if not parquet_files:
        return pd.DataFrame(columns=columns)

    tables = []
    for path in parquet_files:
        try:
            tables.append(pq.read_table(path, columns=columns))
        except Exception as exc:
            logger.warning("Skipping %s: %s", path, exc)

    if not tables:
        return pd.DataFrame(columns=columns)

    df = pd.concat([t.to_pandas() for t in tables], ignore_index=True)
    return df


def post_batches(endpoint: str, records: List[Dict[str, Any]]) -> None:
    if not records:
        return
    headers = {"X-API-Key": INGEST_API_KEY, "Content-Type": "application/json"}
    url = f"{INGEST_API_URL}{endpoint}"
    for i in range(0, len(records), BATCH_SIZE):
        batch = records[i : i + BATCH_SIZE]
        resp = requests.post(url, json=batch, headers=headers, timeout=15)
        resp.raise_for_status()
    logger.info("Synced %d records to %s", len(records), endpoint)


def sync_once() -> None:
    silver_cols = ["symbol", "minute", "open", "high", "low", "close", "volume"]
    silver_df = read_hudi_parquet(os.path.join(LAKE_PATH, "silver"), silver_cols)
    if not silver_df.empty:
        silver_df = silver_df.drop_duplicates(subset=["symbol", "minute"], keep="last")
        silver_df["minute"] = pd.to_datetime(silver_df["minute"], utc=True).dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        post_batches("/ingest/silver", silver_df.to_dict(orient="records"))

    gold_cols = [
        "symbol",
        "window_end",
        "sma",
        "volatility",
        "is_anomaly",
        "cluster",
        "distance_to_centroid",
    ]
    gold_df = read_hudi_parquet(os.path.join(LAKE_PATH, "gold"), gold_cols)
    if not gold_df.empty:
        gold_df = gold_df.drop_duplicates(subset=["symbol", "window_end"], keep="last")
        gold_df["window_end"] = pd.to_datetime(gold_df["window_end"], utc=True).dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        gold_df = gold_df.where(pd.notnull(gold_df), None)
        post_batches("/ingest/gold", gold_df.to_dict(orient="records"))


def main() -> None:
    if not INGEST_API_KEY:
        logger.warning("INGEST_API_KEY is empty; Machine 2 API will reject requests.")
    logger.info("Starting lightweight Parquet sync -> %s (interval=%ds)", INGEST_API_URL, SYNC_INTERVAL_SEC)
    while True:
        try:
            sync_once()
        except Exception as exc:
            logger.error("Sync error: %s", exc)
        time.sleep(SYNC_INTERVAL_SEC)


if __name__ == "__main__":
    main()
