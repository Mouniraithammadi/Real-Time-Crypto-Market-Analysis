"""
gold_job.py
───────────
Part 3 – Processing  |  Kafka ticks → Gold indicators + KMeans anomaly alerts

Reads raw crypto trade ticks from Kafka in Structured Streaming, aggregates
them on a 5-minute sliding window (1-minute slide) with a 2-minute watermark,
computes real technical indicators (SMA, EMA, volatility as std dev of returns,
volume_ratio, and return) using a 60-minute rolling window per symbol, applies
the pre-trained KMeans model to flag anomalies (> 99th-percentile centroid
distance), and upserts into two Hudi tables:
  • LAKE_PATH/gold        — OHLCV + indicators + cluster + is_anomaly
  • LAKE_PATH/gold/alerts — anomaly records only

Usage
-----
spark-submit \\
  --packages org.apache.hudi:hudi-spark3.4-bundle_2.12:0.14.1,\\
             org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 \\
  spark/gold_job.py
"""

from datetime import timedelta
import json
import math
import os
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Tuple

from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    avg as spark_avg,
    coalesce,
    col,
    sum as spark_sum,
    concat,
    date_format,
    first,
    from_json,
    last,
    lit,
    max as spark_max,
    min as spark_min,
    udf,
    window,
)
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ─── Configuration ────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "prix")
LAKE_PATH = os.getenv("LAKE_PATH", "./data")
MODEL_PATH = os.getenv("MODEL_PATH", "./models/kmeans_model")
WATERMARK = os.getenv("WATERMARK", "2 minutes")
WINDOW_DUR = os.getenv("WINDOW", "5 minutes")
SLIDE_DUR = os.getenv("SLIDE", "1 minute")

ROLLING_PERIODS = 5
EMA_ALPHA = 2.0 / (ROLLING_PERIODS + 1.0)
HISTORY_LOOKBACK_MINUTES = 60

GOLD_PATH = os.path.join(LAKE_PATH, "gold")
ALERTS_PATH = os.path.join(LAKE_PATH, "gold", "alerts")
CHECKPOINT_GOLD = os.path.join(LAKE_PATH, "_checkpoints", "gold")

TICK_SCHEMA = StructType([
    StructField("symbol", StringType(), nullable=False),
    StructField("price", DoubleType(), nullable=False),
    StructField("quantity", DoubleType(), nullable=False),
    StructField("event_time", TimestampType(), nullable=False),
    StructField("trade_id", LongType(), nullable=False),
])

BASE_INDICATOR_COLS = [
    "record_key",
    "symbol",
    "window_start",
    "window_end",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "sma",
]

FEATURE_SCHEMA = StructType([
    StructField("record_key", StringType(), False),
    StructField("symbol", StringType(), False),
    StructField("window_start", TimestampType(), False),
    StructField("window_end", TimestampType(), False),
    StructField("open", DoubleType(), False),
    StructField("high", DoubleType(), False),
    StructField("low", DoubleType(), False),
    StructField("close", DoubleType(), False),
    StructField("volume", DoubleType(), False),
    StructField("sma", DoubleType(), False),
    StructField("ema", DoubleType(), False),
    StructField("volatility", DoubleType(), False),
    StructField("volume_ratio", DoubleType(), False),
    StructField("return", DoubleType(), False),
])

HUDI_GOLD = {
    "hoodie.table.name": "gold_indicators",
    "hoodie.datasource.write.recordkey.field": "record_key",
    "hoodie.datasource.write.precombine.field": "window_end",
    "hoodie.datasource.write.operation": "upsert",
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
    "hoodie.datasource.write.partitionpath.field": "symbol",
    "hoodie.datasource.hive_sync.enable": "false",
    "hoodie.upsert.shuffle.parallelism": "4",
    "hoodie.insert.shuffle.parallelism": "4",
}

HUDI_ALERTS = {
    "hoodie.table.name": "gold_alerts",
    "hoodie.datasource.write.recordkey.field": "record_key",
    "hoodie.datasource.write.precombine.field": "window_end",
    "hoodie.datasource.write.operation": "upsert",
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
    "hoodie.datasource.write.partitionpath.field": "symbol",
    "hoodie.datasource.hive_sync.enable": "false",
    "hoodie.upsert.shuffle.parallelism": "4",
    "hoodie.insert.shuffle.parallelism": "4",
}


def build_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("gold_job")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config(
            "spark.sql.extensions",
            "org.apache.spark.sql.hudi.HoodieSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.hudi.catalog.HoodieCatalog",
        )
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def load_model_and_threshold(model_path: str = MODEL_PATH) -> Tuple[PipelineModel, float]:
    """Load the saved PipelineModel and 99th-percentile threshold."""
    model = PipelineModel.load(model_path)
    threshold_file = os.path.join(model_path, "threshold.json")
    with open(threshold_file, encoding="utf-8") as fh:
        threshold = float(json.load(fh)["threshold"])
    return model, threshold


def euclidean_distance_udf(centers: List[List[float]]):
    """Return a UDF that computes Euclidean distance from a feature vector to its centroid."""
    plain_centers = [[float(v) for v in c] for c in centers]

    def _dist(features, cluster):
        if features is None or cluster is None:
            return None
        center = plain_centers[int(cluster)]
        return float(math.sqrt(sum((float(a) - b) ** 2 for a, b in zip(features, center))))

    return udf(_dist, DoubleType())


def compute_ema_series(
    rows: Iterable[Tuple[str, object, float]],
    alpha: float = EMA_ALPHA,
) -> Dict[Tuple[str, object], float]:
    """Compute exact recursive EMA per symbol ordered by window_end."""
    grouped: Dict[str, List[Tuple[object, float]]] = {}
    for symbol, window_end, close_val in rows:
        if close_val is None or math.isnan(float(close_val)):
            continue
        grouped.setdefault(symbol, []).append((window_end, float(close_val)))

    ema_map: Dict[Tuple[str, object], float] = {}
    for symbol, series in grouped.items():
        series.sort(key=lambda item: item[0])
        prev_ema = None
        for window_end, close_val in series:
            if prev_ema is None:
                ema_val = close_val
            else:
                ema_val = alpha * close_val + (1.0 - alpha) * prev_ema
            ema_map[(symbol, window_end)] = float(ema_val)
            prev_ema = ema_val
    return ema_map


def seed_history_cache(spark: SparkSession, gold_path: str) -> Dict[str, Dict[str, dict]]:
    """Load up to the last HISTORY_LOOKBACK_MINUTES per symbol from Gold once at startup."""
    cache: Dict[str, Dict[str, dict]] = {}
    if not (Path(gold_path) / ".hoodie").exists():
        return cache
    try:
        df = spark.read.format("hudi").load(gold_path)
        max_ts = df.agg(spark_max("window_end").alias("m")).collect()[0]["m"]
        if max_ts is None:
            return cache
        cutoff = max_ts - timedelta(minutes=HISTORY_LOOKBACK_MINUTES)
        rows = (
            df.filter(col("window_end") >= lit(cutoff))
            .select(*BASE_INDICATOR_COLS)
            .collect()
        )
        for r in rows:
            d = r.asDict()
            cache.setdefault(d["symbol"], {})[d["record_key"]] = d
        print(f"[gold_job] Seeded rolling history cache with {len(rows)} recent rows")
    except Exception as exc:
        print(f"[gold_job] Skipping history cache seed ({exc})")
    return cache


def _sample_stddev(values: List[float]) -> float:
    n = len(values)
    if n < 2:
        return 0.0
    mean = sum(values) / n
    var = sum((v - mean) ** 2 for v in values) / (n - 1)
    return math.sqrt(max(0.0, var))


def enrich_batch_indicators(
    batch_df: DataFrame,
    gold_path: str = GOLD_PATH,
    history_cache: Optional[Dict[str, Dict[str, dict]]] = None,
) -> DataFrame:
    """
    Compute real return, volatility (sample std dev of returns), volume_ratio,
    and recursive EMA for the current micro-batch using a rolling history window.
    """
    spark = batch_df.sparkSession
    if history_cache is None:
        history_cache = seed_history_cache(spark, gold_path)

    batch_rows = [r.asDict() for r in batch_df.select(*BASE_INDICATOR_COLS).collect()]
    if not batch_rows:
        return spark.createDataFrame([], schema=FEATURE_SCHEMA)

    batch_keys = {r["record_key"] for r in batch_rows}
    for row in batch_rows:
        sym = row["symbol"]
        history_cache.setdefault(sym, {})[row["record_key"]] = row

    # Prune cache entries older than lookback relative to latest window_end per symbol
    for sym, sym_map in history_cache.items():
        latest = max(item["window_end"] for item in sym_map.values())
        cutoff = latest - timedelta(minutes=HISTORY_LOOKBACK_MINUTES)
        history_cache[sym] = {
            k: v for k, v in sym_map.items() if v["window_end"] >= cutoff
        }

    ema_input = [
        (sym, item["window_end"], item["close"])
        for sym, sym_map in history_cache.items()
        for item in sym_map.values()
    ]
    ema_map = compute_ema_series(ema_input)

    enriched_rows = []
    for sym, sym_map in history_cache.items():
        ordered = sorted(sym_map.values(), key=lambda x: x["window_end"])
        returns: List[float] = []
        volumes: List[float] = []
        prev_close: Optional[float] = None

        for item in ordered:
            open_p = float(item["open"])
            close_p = float(item["close"])
            vol = float(item["volume"])

            if prev_close is not None and prev_close > 0:
                ret = (close_p - prev_close) / prev_close
            elif open_p > 0:
                ret = (close_p - open_p) / open_p
            else:
                ret = 0.0
            prev_close = close_p

            returns.append(ret)
            volumes.append(vol)

            if item["record_key"] not in batch_keys:
                continue

            recent_rets = returns[-ROLLING_PERIODS:]
            recent_vols = volumes[-ROLLING_PERIODS:]
            vol_avg = sum(recent_vols) / len(recent_vols) if recent_vols else 0.0
            vol_ratio = (vol / vol_avg) if vol_avg > 0 else 1.0
            volatility = _sample_stddev(recent_rets)
            ema_val = ema_map.get((sym, item["window_end"]), close_p)

            enriched_rows.append((
                item["record_key"],
                sym,
                item["window_start"],
                item["window_end"],
                open_p,
                float(item["high"]),
                float(item["low"]),
                close_p,
                vol,
                float(item["sma"]),
                float(ema_val),
                float(volatility),
                float(vol_ratio),
                float(ret),
            ))

    return spark.createDataFrame(enriched_rows, schema=FEATURE_SCHEMA)


def process_batch(
    batch_df: DataFrame,
    batch_id: int,
    model: PipelineModel,
    threshold: float,
    gold_path: str = GOLD_PATH,
    alerts_path: str = ALERTS_PATH,
    history_cache: Optional[Dict[str, Dict[str, dict]]] = None,
) -> None:
    """
    foreachBatch handler:
      1. Compute rolling indicators (EMA, return, stddev(return), volume_ratio).
      2. Apply KMeans pipeline cleanly without null-assembly failures.
      3. Compute distance to assigned centroid and flag anomalies.
      4. Upsert all rows to Gold and anomaly rows to Gold/alerts.
    """
    if batch_df.isEmpty():
        return

    feature_df = enrich_batch_indicators(
        batch_df,
        gold_path=gold_path,
        history_cache=history_cache,
    )
    if feature_df.isEmpty():
        return

    kmeans_model = model.stages[-1]
    centers = kmeans_model.clusterCenters()
    dist_udf = euclidean_distance_udf(centers)

    predictions = model.transform(feature_df)

    enriched = (
        predictions
        .withColumn("distance_to_centroid", dist_udf(col("features"), col("cluster")))
        .withColumn("is_anomaly", coalesce(col("distance_to_centroid") > lit(threshold), lit(False)))
        .drop("raw_features", "features")
        .cache()
    )

    try:
        (
            enriched.write
            .format("hudi")
            .options(**HUDI_GOLD)
            .mode("append")
            .save(gold_path)
        )

        alerts = enriched.filter(col("is_anomaly") == True)  # noqa: E712
        alert_count = alerts.count()
        if alert_count > 0:
            (
                alerts.write
                .format("hudi")
                .options(**HUDI_ALERTS)
                .mode("append")
                .save(alerts_path)
            )
            print(f"[gold_job] batch {batch_id}: wrote {alert_count} anomaly alert(s)")
        else:
            print(f"[gold_job] batch {batch_id}: wrote {enriched.count()} Gold row(s), 0 anomalies")
    finally:
        enriched.unpersist()


def main() -> None:
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    model, threshold = load_model_and_threshold()
    print(f"[gold_job] Loaded KMeans model from {MODEL_PATH}, threshold={threshold:.6f}")

    history_cache = seed_history_cache(spark, GOLD_PATH)

    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    ticks = (
        raw_stream
        .selectExpr("CAST(value AS STRING) AS json_str")
        .select(from_json(col("json_str"), TICK_SCHEMA).alias("tick"))
        .select("tick.*")
        .filter(
            col("trade_id").isNotNull()
            & col("symbol").isNotNull()
            & col("price").isNotNull()
            & col("quantity").isNotNull()
            & col("event_time").isNotNull()
        )
    )

    indicators = (
        ticks
        .withWatermark("event_time", WATERMARK)
        .groupBy(
            col("symbol"),
            window(col("event_time"), WINDOW_DUR, SLIDE_DUR).alias("win"),
        )
        .agg(
            first("price", ignorenulls=True).alias("open"),
            spark_max("price").alias("high"),
            spark_min("price").alias("low"),
            last("price", ignorenulls=True).alias("close"),
            spark_sum("quantity").alias("volume"),
            spark_avg("price").alias("sma"),
        )
        .withColumn("window_start", col("win.start"))
        .withColumn("window_end", col("win.end"))
        .withColumn(
            "record_key",
            concat(
                col("symbol"),
                lit("_"),
                date_format(col("win.start"), "yyyy-MM-dd'T'HH:mm"),
            ),
        )
        .select(*BASE_INDICATOR_COLS)
    )

    query = (
        indicators.writeStream
        .foreachBatch(
            lambda df, bid: process_batch(
                df,
                bid,
                model,
                threshold,
                history_cache=history_cache,
            )
        )
        .option("checkpointLocation", CHECKPOINT_GOLD)
        .trigger(processingTime="1 minute")
        .outputMode("update")
        .start()
    )

    print(f"[gold_job] Streaming Gold indicators -> {GOLD_PATH}")
    print(f"[gold_job] Anomaly alerts            -> {ALERTS_PATH}")
    query.awaitTermination()


if __name__ == "__main__":
    main()
