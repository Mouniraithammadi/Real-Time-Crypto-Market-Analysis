"""Refresh a read-only Grafana projection of Hudi snapshots, independently of Airflow.

gold_job writes enriched rows under gold. gold_schema instead initializes
gold/indicators and gold/alerts (timestamp, alert_id, cluster_id instead of
window_end, record_key, cluster). Prefer the embedded flag to avoid double
counting. Gold EMA currently copies SMA and volume_ratio is constant: the
dashboard computes EMA from Silver, uses actual volume and labels the current
volatility as price stddev/mean, not the standard deviation of returns.
"""
import logging
import os
import time
from pathlib import Path

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession, functions as F

ROOT = Path(os.environ["LAKE_PATH"])
INTERVAL = max(10, int(os.getenv("SYNC_SECONDS", "60")))
HEARTBEAT = Path("/tmp/sync-ok")
SCHEMA = """
CREATE TABLE IF NOT EXISTS silver_ohlcv (
    symbol text NOT NULL, minute timestamptz NOT NULL,
    open double precision, high double precision, low double precision,
    close double precision, volume double precision, PRIMARY KEY(symbol, minute)
);
CREATE TABLE IF NOT EXISTS gold_indicators (
    symbol text NOT NULL, window_end timestamptz NOT NULL,
    sma double precision, volatility double precision, is_anomaly boolean,
    cluster integer, distance_to_centroid double precision,
    PRIMARY KEY(symbol, window_end)
);
"""


def connect():
    return psycopg2.connect(connect_timeout=10, options="-c timezone=UTC")


def initialize():
    db = connect()
    try:
        with db, db.cursor() as cur:
            cur.execute(SCHEMA)
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname='grafana_reader'")
            if not cur.fetchone():
                cur.execute("CREATE ROLE grafana_reader LOGIN")
            cur.execute("ALTER ROLE grafana_reader PASSWORD %s", (os.environ["READER_PASSWORD"],))
            cur.execute("GRANT SELECT ON silver_ohlcv, gold_indicators TO grafana_reader")
    finally:
        db.close()


def read(spark, path):
    return spark.read.format("hudi").load(str(path))


def indicators(spark, path):
    gold = read(spark, path)
    keys = ["symbol", "window_end"]
    metrics = ["sma", "volatility"]
    markers = ["is_anomaly", "cluster", "distance_to_centroid"]
    if "is_anomaly" in gold.columns:
        return gold.select(*keys, *metrics, *markers)

    alerts = ROOT / "gold" / "alerts"
    base = gold.select(*keys, *metrics)
    if not (alerts / ".hoodie").exists():
        return base.select("*", *[F.lit(None).alias(k) for k in markers])
    events = read(spark, alerts)
    if "timestamp" in events.columns:
        events = events.withColumnRenamed("timestamp", "window_end").withColumnRenamed("cluster_id", "cluster")
    events = events.groupBy(*keys).agg(
        F.max_by("cluster", "distance_to_centroid").alias("cluster"),
        F.max("distance_to_centroid").alias("distance_to_centroid"))
    return (base.join(events.withColumn("is_anomaly", F.lit(True)), keys, "full")
            .fillna({"is_anomaly": False}).select(*keys, *metrics, *markers))


def publish(table, frame):
    # Only fixed application identifiers are interpolated. Values are bound.
    # Stage the full snapshot so late corrections and deletions are reflected.
    columns = frame.columns
    key = ", ".join(columns[:2])
    values = ", ".join(columns[2:])
    db = connect()
    try:
        with db, db.cursor() as cur:
            cur.execute(f"CREATE TEMP TABLE stage (LIKE {table} INCLUDING INDEXES) ON COMMIT DROP")
            execute_values(cur, f"INSERT INTO stage ({', '.join(columns)}) VALUES %s",
                           (tuple(row) for row in frame.toLocalIterator()), page_size=1000)
            cur.execute(f"""
                INSERT INTO {table} AS existing SELECT * FROM stage
                ON CONFLICT ({key}) DO UPDATE SET ({values}) =
                    ({', '.join('excluded.' + name for name in columns[2:])})
                WHERE existing.* IS DISTINCT FROM excluded.*
            """)
            changed = cur.rowcount
            cur.execute(f"""DELETE FROM {table} t WHERE NOT EXISTS
                (SELECT 1 FROM stage s WHERE s.symbol=t.symbol
                 AND s.{columns[1]}=t.{columns[1]})""")
            logging.info("%s: %d inserted/updated, %d removed", table, changed, cur.rowcount)
    finally:
        db.close()


def refresh(spark):
    silver = ROOT / "silver"
    gold = ROOT / "gold"
    if not (gold / ".hoodie").exists():
        gold = gold / "indicators"
    ok = True
    for table, path in (("silver_ohlcv", silver), ("gold_indicators", gold)):
        if not (path / ".hoodie").is_dir():
            logging.warning("Waiting for Hudi at %s", path)
            continue
        try:
            if table == "silver_ohlcv":
                frame = read(spark, path).select("symbol", "minute", "open", "high", "low", "close", "volume")
            else:
                frame = indicators(spark, path)
            publish(table, frame)
        except Exception:
            logging.exception("%s refresh rolled back", table)
            ok = False
    if ok:
        HEARTBEAT.touch()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    initialize()
    with (SparkSession.builder.master("local[1]").config("spark.driver.memory", "460m").appName("CryptoGrafana")
          .config("spark.jars.packages", "org.apache.hudi:hudi-spark3.4-bundle_2.12:0.14.1")
          .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
          .config("spark.sql.session.timeZone", "UTC")
          .config("spark.sql.shuffle.partitions", "4").getOrCreate()) as session:
        session.sparkContext.setLogLevel("WARN")
        while True:
            refresh(session)
            time.sleep(INTERVAL)
