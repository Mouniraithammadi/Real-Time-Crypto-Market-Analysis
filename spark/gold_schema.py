"""
gold_schema.py
──────────────
Part 2 – Storage  |  Gold Layer Hudi Table Schemas & Initialization

Defines and initializes the two Gold Hudi tables so downstream consumers
(Dev 3 processing/ML, Dev 4 Grafana/Airflow) have ready-to-use schemas:
  • LAKE_PATH/gold/indicators
  • LAKE_PATH/gold/alerts

Usage
-----
spark-submit \\
  --packages org.apache.hudi:hudi-spark3.4-bundle_2.12:0.14.1 \\
  spark/gold_schema.py
"""

import os

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ─── Configuration ────────────────────────────────────────────────────────────
LAKE_PATH = os.getenv("LAKE_PATH", "./data")
INDICATORS_PATH = os.path.join(LAKE_PATH, "gold", "indicators")
ALERTS_PATH     = os.path.join(LAKE_PATH, "gold", "alerts")

GOLD_INDICATORS_SCHEMA = StructType([
    StructField("record_key",   StringType(),    nullable=False),
    StructField("symbol",       StringType(),    nullable=False),
    StructField("window_start", TimestampType(), nullable=False),
    StructField("window_end",   TimestampType(), nullable=False),
    StructField("sma",          DoubleType(),    nullable=True),
    StructField("ema",          DoubleType(),    nullable=True),
    StructField("volatility",   DoubleType(),    nullable=True),
    StructField("volume_ratio", DoubleType(),    nullable=True),
    StructField("event_time",   TimestampType(), nullable=False),
])

GOLD_ALERTS_SCHEMA = StructType([
    StructField("alert_id",             StringType(),    nullable=False),
    StructField("symbol",               StringType(),    nullable=False),
    StructField("timestamp",            TimestampType(), nullable=False),
    StructField("return_val",           DoubleType(),    nullable=True),
    StructField("volatility",           DoubleType(),    nullable=True),
    StructField("volume_ratio",         DoubleType(),    nullable=True),
    StructField("cluster_id",           IntegerType(),   nullable=True),
    StructField("distance_to_centroid", DoubleType(),    nullable=True),
    StructField("event_time",           TimestampType(), nullable=False),
])

HUDI_INDICATORS_OPTIONS = {
    "hoodie.table.name":                           "gold_indicators",
    "hoodie.datasource.write.table.type":          "COPY_ON_WRITE",
    "hoodie.datasource.write.operation":           "upsert",
    "hoodie.datasource.write.recordkey.field":     "record_key",
    "hoodie.datasource.write.precombine.field":    "event_time",
    "hoodie.datasource.write.partitionpath.field": "symbol",
    "hoodie.datasource.hive_sync.enable":          "false",
}

HUDI_ALERTS_OPTIONS = {
    "hoodie.table.name":                           "gold_alerts",
    "hoodie.datasource.write.table.type":          "COPY_ON_WRITE",
    "hoodie.datasource.write.operation":           "insert",
    "hoodie.datasource.write.recordkey.field":     "alert_id",
    "hoodie.datasource.write.precombine.field":    "event_time",
    "hoodie.datasource.write.partitionpath.field": "symbol",
    "hoodie.datasource.hive_sync.enable":          "false",
}


def build_spark_session() -> SparkSession:
    """Create a SparkSession configured for Apache Hudi."""
    return (
        SparkSession.builder
        .appName("CryptoLakehouse-GoldSchemaInit")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config(
            "spark.sql.extensions",
            "org.apache.spark.sql.hudi.HoodieSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.hudi.catalog.HoodieCatalog",
        )
        .getOrCreate()
    )


def init_gold_tables(spark: SparkSession, lake_path: str = LAKE_PATH) -> None:
    """Initialize empty Hudi tables for Gold indicators and alerts if absent."""
    indicators_path = os.path.join(lake_path, "gold", "indicators")
    alerts_path = os.path.join(lake_path, "gold", "alerts")

    empty_indicators = spark.createDataFrame([], GOLD_INDICATORS_SCHEMA)
    (
        empty_indicators.write
        .format("hudi")
        .options(**HUDI_INDICATORS_OPTIONS)
        .mode("ignore")
        .save(indicators_path)
    )

    empty_alerts = spark.createDataFrame([], GOLD_ALERTS_SCHEMA)
    (
        empty_alerts.write
        .format("hudi")
        .options(**HUDI_ALERTS_OPTIONS)
        .mode("ignore")
        .save(alerts_path)
    )


def main() -> None:
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    init_gold_tables(spark, LAKE_PATH)
    print(f"Gold Hudi tables initialized under {os.path.join(LAKE_PATH, 'gold')}")


if __name__ == "__main__":
    main()
