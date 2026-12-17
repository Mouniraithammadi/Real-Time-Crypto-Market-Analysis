"""
test_part3_processing.py
────────────────────────
Standalone validation tests for Part 3 (Processing – Gold indicators, KMeans ML, Spark SQL).

Usage
-----
docker exec spark /opt/spark/bin/spark-submit \\
  --packages org.apache.hudi:hudi-spark3.4-bundle_2.12:0.14.1 \\
  tests/test_part3_processing.py
"""

from datetime import datetime, timedelta, timezone
import os
import shutil
import sys
import tempfile

from pyspark.sql import SparkSession

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(REPO_ROOT, "spark"))

import gold_job  # noqa: E402
import run_queries  # noqa: E402
import train_kmeans  # noqa: E402


def build_test_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("Test-Part3-Processing")
        .master("local[2]")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config(
            "spark.sql.extensions",
            "org.apache.spark.sql.hudi.HoodieSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.hudi.catalog.HoodieCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


def test_ema_series() -> None:
    t0 = datetime(2026, 12, 17, 10, 0, tzinfo=timezone.utc)
    ema = gold_job.compute_ema_series([
        ("BTCUSDT", t0, 100.0),
        ("BTCUSDT", t0 + timedelta(minutes=1), 103.0),
    ], alpha=1.0 / 3.0)
    assert abs(ema[("BTCUSDT", t0)] - 100.0) < 1e-9
    assert abs(ema[("BTCUSDT", t0 + timedelta(minutes=1))] - 101.0) < 1e-9
    print("[PASS] Recursive EMA calculation")


def test_train_gold_and_queries(spark: SparkSession, tmp_dir: str) -> None:
    now_utc = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    base_time = now_utc - timedelta(minutes=30)

    # 1. Build 25 minutes of OHLCV training data for BTCUSDT and ETHUSDT
    train_rows = []
    for i in range(25):
        ts = base_time + timedelta(minutes=i)
        btc_close = 50000.0 + (i % 5) * 10.0
        eth_close = 3000.0 + (i % 5) * 2.0
        train_rows.append(("BTCUSDT", ts, btc_close - 5.0, btc_close + 5.0, btc_close - 10.0, btc_close, 10.0 + i % 3))
        train_rows.append(("ETHUSDT", ts, eth_close - 1.0, eth_close + 1.0, eth_close - 2.0, eth_close, 50.0 + i % 4))

    train_df = spark.createDataFrame(
        train_rows,
        schema=["symbol", "minute", "open", "high", "low", "close", "volume"],
    )
    train_parquet = os.path.join(tmp_dir, "train.parquet")
    train_df.write.mode("overwrite").parquet(train_parquet)

    model_dir = os.path.join(tmp_dir, "kmeans_model")
    meta = train_kmeans.train_and_save(
        spark,
        data_path=train_parquet,
        k=3,
        seed=42,
        model_path=model_dir,
        source_label="unit_test",
    )
    assert os.path.isfile(os.path.join(model_dir, "threshold.json"))
    assert meta["training_rows"] > 0
    print("[PASS] KMeans offline training & threshold metadata")

    # 2. Load trained model & test gold_job.process_batch (including 1st-window null edge case + spike anomaly)
    model, threshold = gold_job.load_model_and_threshold(model_dir)
    gold_path = os.path.join(tmp_dir, "gold")
    alerts_path = os.path.join(tmp_dir, "gold", "alerts")

    batch1_rows = []
    for i in range(6):
        w_end = now_utc - timedelta(minutes=6 - i)
        w_start = w_end - timedelta(minutes=5)
        btc_p = 50000.0 + i * 5.0
        eth_p = 3000.0 + i * 0.5
        batch1_rows.append((f"BTCUSDT_{w_start.strftime('%Y-%m-%dT%H:%M')}", "BTCUSDT", w_start, w_end, btc_p, btc_p + 2.0, btc_p - 2.0, btc_p, 10.0, btc_p))
        batch1_rows.append((f"ETHUSDT_{w_start.strftime('%Y-%m-%dT%H:%M')}", "ETHUSDT", w_start, w_end, eth_p, eth_p + 1.0, eth_p - 1.0, eth_p, 50.0, eth_p))

    cols = gold_job.BASE_INDICATOR_COLS
    batch1_df = spark.createDataFrame(batch1_rows, schema=cols)
    gold_job.process_batch(batch1_df, 0, model, threshold, gold_path=gold_path, alerts_path=alerts_path)

    # Second micro-batch injects an extreme price & volume spike to guarantee anomaly flagging
    w_end_spike = now_utc
    w_start_spike = w_end_spike - timedelta(minutes=5)
    spike_rows = [
        (f"BTCUSDT_{w_start_spike.strftime('%Y-%m-%dT%H:%M')}", "BTCUSDT", w_start_spike, w_end_spike, 50000.0, 65000.0, 50000.0, 65000.0, 500.0, 57500.0),
        (f"ETHUSDT_{w_start_spike.strftime('%Y-%m-%dT%H:%M')}", "ETHUSDT", w_start_spike, w_end_spike, 3002.5, 3005.0, 3000.0, 3003.0, 51.0, 3002.8),
    ]
    batch2_df = spark.createDataFrame(spike_rows, schema=cols)
    gold_job.process_batch(batch2_df, 1, model, threshold, gold_path=gold_path, alerts_path=alerts_path)

    gold_read = spark.read.format("hudi").load(gold_path)
    assert gold_read.count() == 14, f"Expected 14 Gold rows, got {gold_read.count()}"
    assert gold_read.filter("ema IS NULL OR volatility IS NULL OR volume_ratio IS NULL").count() == 0

    alerts_read = spark.read.format("hudi").load(alerts_path)
    assert alerts_read.count() >= 1, "Expected at least 1 anomaly alert for spike batch"
    print("[PASS] Gold indicator enrichment, KMeans scoring, & Hudi alerts upsert")

    # 3. Execute Spark SQL queries from spark/queries.sql
    sql_results = run_queries.execute_queries(spark, lake_path=tmp_dir, write_report=True)
    assert len(sql_results) == 4, f"Expected 4 SQL query results, got {len(sql_results)}"
    assert os.path.isfile(os.path.join(tmp_dir, "reports", "sql_analytics_latest.json"))
    print("[PASS] Spark SQL analytical queries execution")


def main() -> None:
    test_ema_series()
    spark = build_test_spark()
    spark.sparkContext.setLogLevel("ERROR")
    tmp_dir = tempfile.mkdtemp(prefix="part3_test_")
    try:
        test_train_gold_and_queries(spark, tmp_dir)
        print("\nAll Part 3 processing tests passed successfully.")
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
        spark.stop()


if __name__ == "__main__":
    main()

