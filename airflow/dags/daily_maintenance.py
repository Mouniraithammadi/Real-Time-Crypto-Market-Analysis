"""Daily Silver maintenance and UTC market report. Requires local Spark 3.4.1."""
import json
import logging
import os
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowFailException
from airflow.operators.python import get_current_context

LAKE = Path(os.getenv("LAKE_PATH", "./data")).resolve()
SILVER = LAKE / "silver"
GOLD = LAKE / "gold"
SYMBOLS = sorted({s.strip().upper() for s in os.getenv(
    "SYMBOLS", "BTCUSDT,ETHUSDT,BNBUSDT,SOLUSDT"
).split(",") if s.strip()})


def session():
    from pyspark.sql import SparkSession

    spark = (SparkSession.builder.master("local[2]").appName("daily_maintenance")
             .config("spark.jars.packages", "org.apache.hudi:hudi-spark3.4-bundle_2.12:0.14.1")
             .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
             .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def report_day():
    ctx = get_current_context()
    run = ctx["dag_run"]
    # Before 02:00, a manual run's inferred interval can end yesterday.
    manual = run.run_type == "manual"
    reference = run.start_date if manual else ctx["data_interval_end"]
    today = reference.astimezone(timezone.utc).date()
    value = (run.conf or {}).get("day") if manual else None
    day = date.fromisoformat(value) if value else today - timedelta(days=1)
    if day >= today or day >= datetime.now(timezone.utc).date():
        raise AirflowFailException("Choose a completed UTC day (YYYY-MM-DD)")
    return day


def daily_rows(spark, path, field, day):
    from pyspark.sql import functions as F

    ts = F.col(field)
    return spark.read.format("hudi").load(str(path)).where(
        (ts >= F.lit(day.isoformat()).cast("timestamp")) &
        (ts < F.lit((day + timedelta(days=1)).isoformat()).cast("timestamp"))
    )


def check_minutes(rows, symbols):
    seen = {s: set() for s in symbols}
    errors = {s: dict(duplicates=0, null_rows=0) for s in symbols}
    for row in rows:
        symbol = row.symbol
        seen.setdefault(symbol, set())
        counts = errors.setdefault(symbol, dict(duplicates=0, null_rows=0))
        minute = row.minute_index
        counts["duplicates"] += int(minute in seen[symbol])
        seen[symbol].add(minute)
        counts["null_rows"] += int(any(row[k] is None for k in ("open", "high", "low", "close", "volume")))
    for symbol, minutes in seen.items():
        missing = sorted(set(range(1440)) - minutes)
        errors[symbol].update(missing_minutes=len(missing),
                              first_gaps=[f"{i//60:02}:{i%60:02}" for i in missing[:10]])
    return errors


with DAG(
    "daily_maintenance", start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule="0 2 * * *", catchup=False, max_active_runs=1,
    default_args={"owner": "aimane", "retries": 2, "retry_delay": timedelta(minutes=5),
                  "execution_timeout": timedelta(minutes=45)},
    tags=["crypto", "hudi"],
) as dag:
    @task
    def trigger_hudi_compaction():
        logging.info("Reporting day: %s UTC", report_day())
        if not (SILVER / ".hoodie").is_dir():
            raise FileNotFoundError(f"No Silver Hudi table at {SILVER}")
        with session() as spark:
            path = SILVER.as_posix().replace("'", "''")
            # Schedule eligible log files, then execute pending plans (including retries).
            for op in ("schedule", "run"):
                result = spark.sql(f"CALL run_compaction(op => '{op}', path => '{path}')").collect()
                logging.info("Silver compaction %s: %s", op, result)
            spark.sql(f"CALL show_compaction(path => '{path}', limit => 5)").show(truncate=False)

    @task
    def data_quality_check():
        day = report_day()
        with session() as spark:
            rows = daily_rows(spark, SILVER, "minute", day).selectExpr(
                "symbol", "hour(minute)*60 + minute(minute) AS minute_index",
                "open", "high", "low", "close", "volume")
            quality = check_minutes(rows.toLocalIterator(), SYMBOLS)
            logging.info("Silver %s UTC: %s", day, quality)
            return quality

    @task
    def generate_daily_report(quality):
        from pyspark.sql import functions as F

        day = report_day()
        with session() as spark:
            candles = daily_rows(spark, SILVER, "minute", day)
            prices = candles.groupBy("symbol").agg(
                F.min_by("open", "minute").alias("opening"),
                F.max_by("close", "minute").alias("closing"))
            movers = (prices.where("opening > 0 AND closing IS NOT NULL")
                      .withColumn("change_pct", 100 * (F.col("closing") / F.col("opening") - 1))
                      .orderBy(F.abs("change_pct").desc(), "symbol"))
            indicators = GOLD if (GOLD / ".hoodie").exists() else GOLD / "indicators"
            volatility, counts = {}, None
            anomaly_source = None
            if (indicators / ".hoodie").exists():
                gold = daily_rows(spark, indicators, "window_end", day)
                volatility = {r.symbol: r.mean for r in gold.groupBy("symbol").agg(
                    F.avg("volatility").alias("mean")).collect()}
                if "is_anomaly" in gold.columns and volatility:
                    counts = gold.where("is_anomaly").select("symbol", "record_key")
                    anomaly_source = "gold/is_anomaly"
            alerts = GOLD / "alerts"
            if counts is None and (alerts / ".hoodie").exists():
                fields = spark.read.format("hudi").load(str(alerts)).columns
                ts, key = ("window_end", "record_key") if "window_end" in fields else ("timestamp", "alert_id")
                counts = daily_rows(spark, alerts, ts, day).select("symbol", key)
                anomaly_source = "gold/alerts"
            anomalies = None
            if counts is not None:
                anomalies = dict.fromkeys(volatility, 0)
                anomalies.update({r.symbol: r["count"] for r in counts.distinct().groupBy("symbol").count().collect()})
                if not anomalies:
                    anomalies = None
            return {"date_utc": day.isoformat(), "quality": quality,
                    "top_movers": [r.asDict() for r in movers.collect()],
                    "mean_gold_volatility": {s: volatility.get(s) for s in quality},
                    "anomaly_source": anomaly_source, "anomalies": anomalies,
                    "total_anomalies": sum(anomalies.values()) if anomalies else None,
                    "gold_available": bool(quality) and all(volatility.get(s) is not None for s in quality)}

    @task
    def save_or_send_report(report):
        folder = LAKE / "reports"
        folder.mkdir(parents=True, exist_ok=True)
        target = folder / (report["date_utc"] + ".json")
        temp = target.with_suffix(".tmp")
        temp.write_text(json.dumps(report, indent=2, allow_nan=False), encoding="utf-8")
        temp.replace(target)
        logging.info("Saved %s", target)
        # Preserve evidence even when the data quality gate fails.
        if any(q["missing_minutes"] or q["duplicates"] or q["null_rows"]
               for q in report["quality"].values()):
            raise AirflowFailException(f"Silver quality failed; see {target}")
        if not report["gold_available"] or report["anomalies"] is None:
            raise AirflowFailException(f"Incomplete Gold data; see {target}")

    checks = data_quality_check()
    trigger_hudi_compaction() >> checks
    save_or_send_report(generate_daily_report(checks))
