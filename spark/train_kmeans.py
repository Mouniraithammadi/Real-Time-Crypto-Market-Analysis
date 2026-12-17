"""
train_kmeans.py
───────────────
Part 3 – MLlib  |  Offline KMeans training for anomaly detection

Loads historical OHLCV data (from Binance REST klines API, a local CSV/Parquet
file, or the Silver Hudi table), engineers three features (return, volatility,
volume_ratio), trains a KMeans pipeline (VectorAssembler + StandardScaler +
KMeans), computes the 99th-percentile distance threshold, and saves both the
model and threshold metadata so ``gold_job.py`` and ``anomaly_stream.py`` can
load them at runtime.

Usage
-----
# Train directly on real historical 1-minute Binance klines (recommended):
spark-submit spark/train_kmeans.py --fetch-binance --hours 48 --k 5

# Or train on a local CSV / Parquet / Silver Hudi table:
spark-submit spark/train_kmeans.py --data_path ./data/historical/klines.csv --k 5 --seed 42
"""

import argparse
import csv
from datetime import datetime, timedelta, timezone
import json
import math
import os
from pathlib import Path
from typing import List, Optional
import urllib.error
import urllib.parse
import urllib.request

from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg as spark_avg,
    col,
    isnan,
    lag,
    stddev,
)
from pyspark.sql.types import DoubleType
from pyspark.sql.window import Window

# ─── Configuration ────────────────────────────────────────────────────────────
LAKE_PATH = os.getenv("LAKE_PATH", "./data")
MODEL_PATH = os.getenv("MODEL_PATH", "./models/kmeans_model")
SYMBOLS = [
    s.strip().upper()
    for s in os.getenv("SYMBOLS", "BTCUSDT,ETHUSDT,BNBUSDT,SOLUSDT").split(",")
    if s.strip()
]
BINANCE_KLINES_URLS = [
    os.getenv("BINANCE_API_URL", "https://api.binance.us/api/v3/klines"),
    "https://data-api.binance.vision/api/v3/klines",
]
K = int(os.getenv("KMEANS_K", "5"))
SEED = int(os.getenv("KMEANS_SEED", "42"))
THRESHOLD_PERCENTILE = 0.99
VOLATILITY_WINDOW = 5  # periods for rolling stddev & volume baseline


def build_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("train_kmeans")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .getOrCreate()
    )


def _fetch_symbol_klines(
    symbol: str,
    start_ms: int,
    end_ms: int,
    interval: str = "1m",
) -> List[dict]:
    """Fetch paginated 1-minute klines from Binance REST API for one symbol."""
    rows: List[dict] = []
    cursor = start_ms
    api_url: Optional[str] = None

    while cursor < end_ms:
        params = urllib.parse.urlencode({
            "symbol": symbol,
            "interval": interval,
            "startTime": cursor,
            "endTime": end_ms,
            "limit": 1000,
        })
        payload = None
        urls_to_try = [api_url] if api_url else BINANCE_KLINES_URLS
        last_err: Optional[Exception] = None
        for base_url in urls_to_try:
            try:
                req = urllib.request.Request(
                    f"{base_url}?{params}",
                    headers={"User-Agent": "crypto-lakehouse/1.0"},
                )
                with urllib.request.urlopen(req, timeout=15) as resp:
                    payload = json.loads(resp.read().decode("utf-8"))
                api_url = base_url
                break
            except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
                last_err = exc

        if payload is None:
            raise RuntimeError(
                f"Failed to fetch Binance klines for {symbol}: {last_err}"
            )
        if not payload:
            break

        for kline in payload:
            open_time_ms = int(kline[0])
            minute_iso = (
                datetime.fromtimestamp(open_time_ms / 1000.0, tz=timezone.utc)
                .strftime("%Y-%m-%d %H:%M:%S")
            )
            rows.append({
                "symbol": symbol,
                "minute": minute_iso,
                "open": float(kline[1]),
                "high": float(kline[2]),
                "low": float(kline[3]),
                "close": float(kline[4]),
                "volume": float(kline[5]),
            })

        last_open_ms = int(payload[-1][0])
        if last_open_ms < cursor or len(payload) < 1000:
            break
        cursor = last_open_ms + 60_000

    return rows


def fetch_binance_klines_csv(
    symbols: List[str],
    hours: int,
    output_csv: str,
) -> str:
    """Download historical 1m klines for all symbols and persist to CSV."""
    end_dt = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    start_dt = end_dt - timedelta(hours=hours)
    start_ms = int(start_dt.timestamp() * 1000)
    end_ms = int(end_dt.timestamp() * 1000)

    all_rows: List[dict] = []
    for sym in symbols:
        sym_rows = _fetch_symbol_klines(sym, start_ms, end_ms)
        print(f"[train_kmeans] Fetched {len(sym_rows)} klines for {sym}")
        all_rows.extend(sym_rows)

    if not all_rows:
        raise RuntimeError("No historical klines fetched from Binance API.")

    out_path = Path(output_csv)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = ["symbol", "minute", "open", "high", "low", "close", "volume"]
    with out_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(all_rows)

    print(f"[train_kmeans] Saved {len(all_rows)} historical candles -> {out_path}")
    return str(out_path)


def load_data(spark: SparkSession, data_path: str):
    """
    Load historical OHLCV data.
    Accepts CSV with columns: symbol, minute (or open_time), open, high, low, close, volume
    or a Hudi/Parquet Silver table with the same schema.
    """
    path_obj = Path(data_path)
    if (path_obj / ".hoodie").exists():
        df = spark.read.format("hudi").load(data_path)
    elif path_obj.suffix.lower() in (".parquet", ""):
        df = spark.read.parquet(data_path)
    else:
        df = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "true")
            .csv(data_path)
        )

    if "minute" not in df.columns and "open_time" in df.columns:
        df = df.withColumnRenamed("open_time", "minute")
    return df


def engineer_features(df):
    """
    Compute:
      return       = (close - prev_close) / prev_close
      volatility   = rolling stddev of return over VOLATILITY_WINDOW periods
      volume_ratio = volume / rolling avg volume over VOLATILITY_WINDOW periods
    """
    sym_time_window = Window.partitionBy("symbol").orderBy("minute")
    rolling_window = (
        Window.partitionBy("symbol")
        .orderBy("minute")
        .rowsBetween(-VOLATILITY_WINDOW + 1, 0)
    )

    df = (
        df
        .filter(col("close").isNotNull() & (col("close") > 0) & col("volume").isNotNull())
        .withColumn("prev_close", lag("close", 1).over(sym_time_window))
        .filter(col("prev_close").isNotNull() & (col("prev_close") > 0))
        .withColumn(
            "return",
            ((col("close") - col("prev_close")) / col("prev_close")).cast(DoubleType()),
        )
        .withColumn("volatility", stddev("return").over(rolling_window))
        .withColumn("rolling_vol", spark_avg("volume").over(rolling_window))
        .filter(col("rolling_vol").isNotNull() & (col("rolling_vol") > 0))
        .withColumn(
            "volume_ratio",
            (col("volume") / col("rolling_vol")).cast(DoubleType()),
        )
        .dropna(subset=["return", "volatility", "volume_ratio"])
        .filter(
            ~isnan(col("return"))
            & ~isnan(col("volatility"))
            & ~isnan(col("volume_ratio"))
        )
    )
    return df


def euclidean_distance(features, center):
    """Compute Euclidean distance between a DenseVector and a list/array center."""
    return math.sqrt(sum((a - b) ** 2 for a, b in zip(features, center)))


def train_and_save(
    spark: SparkSession,
    data_path: Optional[str] = None,
    k: int = K,
    seed: int = SEED,
    model_path: str = MODEL_PATH,
    source_label: Optional[str] = None,
) -> dict:
    """Train KMeans pipeline on historical OHLCV data and save model + threshold."""
    if data_path is None:
        data_path = os.path.join(LAKE_PATH, "silver")
        print(f"[train_kmeans] No data_path provided. Reading Silver table: {data_path}")

    df = load_data(spark, data_path)
    raw_count = df.count()
    print(f"[train_kmeans] Loaded {raw_count} rows from {data_path}")

    df_feat = engineer_features(df).cache()
    feat_count = df_feat.count()
    print(f"[train_kmeans] Rows after feature engineering: {feat_count}")
    if feat_count < k:
        raise ValueError(
            f"Not enough valid feature rows ({feat_count}) to train KMeans with k={k}"
        )

    assembler = VectorAssembler(
        inputCols=["return", "volatility", "volume_ratio"],
        outputCol="raw_features",
        handleInvalid="skip",
    )
    scaler = StandardScaler(
        inputCol="raw_features",
        outputCol="features",
        withMean=True,
        withStd=True,
    )
    kmeans = KMeans(
        featuresCol="features",
        predictionCol="cluster",
        k=k,
        seed=seed,
    )
    pipeline = Pipeline(stages=[assembler, scaler, kmeans])

    print(f"[train_kmeans] Training KMeans with k={k}, seed={seed} ...")
    model = pipeline.fit(df_feat)

    predictions = model.transform(df_feat)
    evaluator = ClusteringEvaluator(
        featuresCol="features",
        predictionCol="cluster",
        metricName="silhouette",
    )
    silhouette = evaluator.evaluate(predictions)
    print(f"[train_kmeans] Silhouette score: {silhouette:.4f}")

    for row in predictions.groupBy("cluster").count().orderBy("cluster").collect():
        print(f"  Cluster {row['cluster']}: {row['count']} points")

    kmeans_model = model.stages[-1]
    centers = kmeans_model.clusterCenters()
    rows = predictions.select("features", "cluster").collect()
    distances = sorted(
        euclidean_distance(row["features"], centers[row["cluster"]])
        for row in rows
    )
    idx = min(int(THRESHOLD_PERCENTILE * len(distances)), len(distances) - 1)
    threshold = float(distances[idx])
    print(f"[train_kmeans] 99th-percentile distance threshold: {threshold:.6f}")

    Path(model_path).mkdir(parents=True, exist_ok=True)
    model.write().overwrite().save(model_path)
    print(f"[train_kmeans] Model saved -> {model_path}")

    meta = {
        "threshold": threshold,
        "percentile": THRESHOLD_PERCENTILE,
        "k": k,
        "seed": seed,
        "silhouette": round(float(silhouette), 4),
        "training_rows": feat_count,
        "features": ["return", "volatility", "volume_ratio"],
        "source": source_label or data_path,
        "trained_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    threshold_file = os.path.join(model_path, "threshold.json")
    with open(threshold_file, "w", encoding="utf-8") as fh:
        json.dump(meta, fh, indent=2)
    print(f"[train_kmeans] Threshold metadata saved -> {threshold_file}")

    df_feat.unpersist()
    return meta


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Offline KMeans trainer for crypto anomalies")
    parser.add_argument("positional_path", nargs="?", help="Optional legacy positional data path")
    parser.add_argument("positional_k", nargs="?", type=int, help="Optional legacy positional k")
    parser.add_argument("--data_path", dest="data_path", help="CSV, Parquet, or Hudi Silver path")
    parser.add_argument("--k", type=int, default=K, help=f"Number of clusters (default: {K})")
    parser.add_argument("--seed", type=int, default=SEED, help=f"Random seed (default: {SEED})")
    parser.add_argument(
        "--fetch-binance",
        action="store_true",
        help="Fetch recent 1m historical klines from Binance REST API before training",
    )
    parser.add_argument(
        "--hours",
        type=int,
        default=48,
        help="Hours of 1m Binance klines to fetch when --fetch-binance is set (default: 48)",
    )
    parser.add_argument(
        "--model-path",
        default=MODEL_PATH,
        help=f"Output model directory (default: {MODEL_PATH})",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    data_path = args.data_path or args.positional_path
    k = args.positional_k if args.positional_k is not None else args.k
    source_label = None

    if args.fetch_binance:
        hist_csv = os.path.join(LAKE_PATH, "historical", "binance_klines_1m.csv")
        data_path = fetch_binance_klines_csv(SYMBOLS, args.hours, hist_csv)
        source_label = f"binance_rest_1m_{args.hours}h"

    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    try:
        train_and_save(
            spark,
            data_path=data_path,
            k=k,
            seed=args.seed,
            model_path=args.model_path,
            source_label=source_label,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
