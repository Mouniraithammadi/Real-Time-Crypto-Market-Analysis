"""
bronze_job.py
─────────────
Part 2 – Storage  |  Kafka (topic "prix") → Hudi Bronze (Copy-on-Write)

Reads raw crypto trade ticks from Kafka in Structured Streaming and writes them
without transformation to LAKE_PATH/bronze as a Hudi Copy-on-Write table
partitioned by symbol.

Usage
-----
spark-submit \\
  --packages org.apache.hudi:hudi-spark3.4-bundle_2.12:0.14.1,\\
             org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 \\
  spark/bronze_job.py
"""

import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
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

BRONZE_PATH       = os.path.join(LAKE_PATH, "bronze")
CHECKPOINT_BRONZE = os.path.join(LAKE_PATH, "_checkpoints", "bronze")

TICK_SCHEMA = StructType([
    StructField("symbol",     StringType(),    nullable=False),
    StructField("price",      DoubleType(),    nullable=False),
    StructField("quantity",   DoubleType(),    nullable=False),
    StructField("event_time", TimestampType(), nullable=False),
    StructField("trade_id",   LongType(),      nullable=False),
])

HUDI_BRONZE_OPTIONS = {
    "hoodie.table.name":                           "bronze_ticks",
    "hoodie.datasource.write.table.type":          "COPY_ON_WRITE",
    "hoodie.datasource.write.operation":           "insert",
    "hoodie.datasource.write.recordkey.field":     "trade_id",
    "hoodie.datasource.write.precombine.field":    "event_time",
    "hoodie.datasource.write.partitionpath.field": "symbol",
    "hoodie.datasource.hive_sync.enable":          "false",
}


def build_spark_session() -> SparkSession:
    """Create a SparkSession configured for Apache Hudi."""
    return (
        SparkSession.builder
        .appName("CryptoLakehouse-Bronze")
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
        .filter(col("symbol").isNotNull() & col("trade_id").isNotNull())
    )

    query = (
        parsed_ticks.writeStream
        .format("hudi")
        .options(**HUDI_BRONZE_OPTIONS)
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_BRONZE)
        .trigger(processingTime="10 seconds")
        .start(BRONZE_PATH)
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
