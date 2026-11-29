"""
silver_job.py
─────────────
Part 2 – Storage  |  Ticks → 1-minute OHLCV in Hudi Silver (Merge-on-Read)

Reads raw trade ticks from Kafka (or Bronze), aggregates them into 1-minute
OHLCV candles per symbol with a watermark for late-arriving data, and upserts
them into LAKE_PATH/silver as a Hudi Merge-on-Read table (inline compaction
disabled; handled by Airflow).

Usage
-----
spark-submit \\
  --packages org.apache.hudi:hudi-spark3.4-bundle_2.12:0.14.1,\\
             org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 \\
  spark/silver_job.py
"""

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    concat,
    date_format,
    first,
    from_json,
    last,
    lit,
    max as spark_max,
    min as spark_min,
    sum as spark_sum,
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
KAFKA_TOPIC     = os.getenv("KAFKA_TOPIC", "prix")
LAKE_PATH       = os.getenv("LAKE_PATH", "./data")
WATERMARK       = os.getenv("WATERMARK", "2 minutes")

SILVER_PATH       = os.path.join(LAKE_PATH, "silver")
CHECKPOINT_SILVER = os.path.join(LAKE_PATH, "_checkpoints", "silver")

TICK_SCHEMA = StructType([
    StructField("symbol",     StringType(),    nullable=False),
    StructField("price",      DoubleType(),    nullable=False),
    StructField("quantity",   DoubleType(),    nullable=False),
    StructField("event_time", TimestampType(), nullable=False),
    StructField("trade_id",   LongType(),      nullable=False),
])

HUDI_SILVER_OPTIONS = {
    "hoodie.table.name":                           "silver_ohlcv",
    "hoodie.datasource.write.table.type":          "MERGE_ON_READ",
    "hoodie.datasource.write.recordkey.field":     "record_key",
    "hoodie.datasource.write.precombine.field":    "event_time",
    "hoodie.datasource.write.operation":           "upsert",
    "hoodie.compact.inline":                       "false",
    "hoodie.datasource.write.partitionpath.field": "symbol",
    "hoodie.datasource.hive_sync.enable":          "false",
}


def build_spark_session() -> SparkSession:
    """Create a SparkSession configured for Apache Hudi."""
    return (
        SparkSession.builder
        .appName("CryptoLakehouse-Silver")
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


def compute_ohlcv_1m(ticks_df: DataFrame, watermark: str = WATERMARK) -> DataFrame:
    """Aggregate raw ticks into 1-minute OHLCV candles with composite record_key."""
    return (
        ticks_df
        .withWatermark("event_time", watermark)
        .groupBy(
            col("symbol"),
            window(col("event_time"), "1 minute").alias("w"),
        )
        .agg(
            first("price", ignorenulls=True).alias("open"),
            spark_max("price").alias("high"),
            spark_min("price").alias("low"),
            last("price", ignorenulls=True).alias("close"),
            spark_sum("quantity").alias("volume"),
            spark_max("event_time").alias("event_time"),
        )
        .withColumn("minute", col("w.start"))
        .withColumn(
            "record_key",
            concat(
                col("symbol"),
                lit("_"),
                date_format(col("minute"), "yyyy-MM-dd HH:mm:ss"),
            ),
        )
        .select(
            "record_key",
            "symbol",
            "minute",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "event_time",
        )
    )


def main() -> None:
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed_ticks = (
        raw_stream
        .selectExpr("CAST(value AS STRING) AS json_str")
        .select(from_json(col("json_str"), TICK_SCHEMA).alias("data"))
        .select("data.*")
        .filter(col("symbol").isNotNull() & col("event_time").isNotNull())
    )

    ohlcv_df = compute_ohlcv_1m(parsed_ticks)

    query = (
        ohlcv_df.writeStream
        .format("hudi")
        .options(**HUDI_SILVER_OPTIONS)
        .outputMode("update")
        .option("checkpointLocation", CHECKPOINT_SILVER)
        .trigger(processingTime="1 minute")
        .start(SILVER_PATH)
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
