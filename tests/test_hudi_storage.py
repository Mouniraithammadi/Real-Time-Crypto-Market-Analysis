"""
test_hudi_storage.py
────────────────────
Standalone validation script for Part 2 (Storage – Apache Hudi Lakehouse).

Tests:
  1. Bronze (Copy-on-Write, insert, partitioned by symbol)
  2. Silver (Merge-on-Read, upsert, composite record_key, late-data update)
  3. Gold   (indicators & alerts schema initialization via gold_schema.py)

Usage
-----
spark-submit \\
  --packages org.apache.hudi:hudi-spark3.4-bundle_2.12:0.14.1 \\
  tests/test_hudi_storage.py
"""

from datetime import datetime
import os
import shutil
import sys
import tempfile

from pyspark.sql import SparkSession

# Allow importing from spark/
REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(REPO_ROOT, "spark"))

from bronze_job import HUDI_BRONZE_OPTIONS, TICK_SCHEMA
from silver_job import HUDI_SILVER_OPTIONS
from gold_schema import init_gold_tables


def build_test_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("Test-Hudi-Storage")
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
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


def test_bronze(spark: SparkSession, lake_path: str) -> None:
    bronze_path = os.path.join(lake_path, "bronze")
    rows = [
        ("BTCUSDT", 67250.0, 0.01, datetime(2026, 11, 25, 10, 15, 3), 1001),
        ("ETHUSDT", 3450.5, 0.25, datetime(2026, 11, 25, 10, 15, 5), 1002),
    ]
    df = spark.createDataFrame(rows, schema=TICK_SCHEMA)
    df.write.format("hudi").options(**HUDI_BRONZE_OPTIONS).mode("append").save(bronze_path)

    assert os.path.isdir(os.path.join(bronze_path, ".hoodie")), "Bronze .hoodie metadata missing"
    read_df = spark.read.format("hudi").load(bronze_path)
    assert read_df.count() == 2, f"Expected 2 Bronze rows, got {read_df.count()}"
    print("[PASS] Bronze CoW insert & partition")


def test_silver(spark: SparkSession, lake_path: str) -> None:
    silver_path = os.path.join(lake_path, "silver")
    assert HUDI_SILVER_OPTIONS["hoodie.datasource.write.table.type"] == "MERGE_ON_READ"
    assert HUDI_SILVER_OPTIONS["hoodie.compact.inline"] == "false"

    initial_rows = [
        (
            "BTCUSDT_2026-11-25 10:15:00",
            "BTCUSDT",
            datetime(2026, 11, 25, 10, 15, 0),
            67200.0,
            67250.0,
            67180.0,
            67240.0,
            1.5,
            datetime(2026, 11, 25, 10, 15, 30),
        )
    ]
    cols = ["record_key", "symbol", "minute", "open", "high", "low", "close", "volume", "event_time"]
    df1 = spark.createDataFrame(initial_rows, schema=cols)
    df1.write.format("hudi").options(**HUDI_SILVER_OPTIONS).mode("append").save(silver_path)

    # Late-arriving tick updates the same 1-minute candle
    late_rows = [
        (
            "BTCUSDT_2026-11-25 10:15:00",
            "BTCUSDT",
            datetime(2026, 11, 25, 10, 15, 0),
            67200.0,
            67300.0,
            67180.0,
            67295.0,
            2.1,
            datetime(2026, 11, 25, 10, 15, 58),
        )
    ]
    df2 = spark.createDataFrame(late_rows, schema=cols)
    df2.write.format("hudi").options(**HUDI_SILVER_OPTIONS).mode("append").save(silver_path)

    read_df = spark.read.format("hudi").load(silver_path)
    assert read_df.count() == 1, f"Expected 1 upserted Silver row, got {read_df.count()}"
    row = read_df.collect()[0]
    assert row["close"] == 67295.0, f"Expected updated close 67295.0, got {row['close']}"
    assert row["high"] == 67300.0, f"Expected updated high 67300.0, got {row['high']}"
    print("[PASS] Silver MoR upsert & late-data update")


def test_gold(spark: SparkSession, lake_path: str) -> None:
    init_gold_tables(spark, lake_path)

    ind_path = os.path.join(lake_path, "gold", "indicators")
    alt_path = os.path.join(lake_path, "gold", "alerts")

    assert os.path.isdir(os.path.join(ind_path, ".hoodie")), "Gold indicators .hoodie missing"
    assert os.path.isdir(os.path.join(alt_path, ".hoodie")), "Gold alerts .hoodie missing"

    ind_cols = set(spark.read.format("hudi").load(ind_path).columns)
    for required in ("symbol", "window_start", "window_end", "sma", "ema", "volatility", "volume_ratio", "event_time"):
        assert required in ind_cols, f"Missing column {required} in gold/indicators"

    alt_cols = set(spark.read.format("hudi").load(alt_path).columns)
    for required in ("alert_id", "symbol", "timestamp", "return_val", "volatility", "volume_ratio", "cluster_id", "distance_to_centroid", "event_time"):
        assert required in alt_cols, f"Missing column {required} in gold/alerts"

    print("[PASS] Gold indicators & alerts schema initialization")


def main() -> None:
    spark = build_test_spark()
    spark.sparkContext.setLogLevel("ERROR")
    tmp_dir = tempfile.mkdtemp(prefix="hudi_storage_test_")
    try:
        test_bronze(spark, tmp_dir)
        test_silver(spark, tmp_dir)
        test_gold(spark, tmp_dir)
        print("\nAll Hudi storage tests passed successfully.")
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
        spark.stop()


if __name__ == "__main__":
    main()
