"""
run_queries.py
──────────────
Part 3 – Spark SQL  |  Execute analytical queries in spark/queries.sql

Loads the Gold (and Alerts) Hudi tables, registers the ``gold`` and ``alerts``
temporary views expected by ``spark/queries.sql``, executes all four analytical
queries, prints the results, and writes a JSON snapshot to
``LAKE_PATH/reports/sql_analytics_latest.json``.

Usage
-----
spark-submit \\
  --packages org.apache.hudi:hudi-spark3.4-bundle_2.12:0.14.1 \\
  spark/run_queries.py
"""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
from typing import Dict, List, Tuple

from pyspark.sql import SparkSession

LAKE_PATH = os.getenv("LAKE_PATH", "./data")
QUERIES_PATH = Path(__file__).resolve().with_name("queries.sql")


def build_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("CryptoLakehouse-SQLAnalytics")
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
        .getOrCreate()
    )


def parse_sql_statements(sql_text: str) -> List[Tuple[str, str]]:
    """Split queries.sql into (title, sql) tuples, stripping comment-only headers."""
    statements: List[Tuple[str, str]] = []
    for raw_stmt in sql_text.split(";"):
        lines = raw_stmt.splitlines()
        title = "Query"
        body_lines: List[str] = []
        for line in lines:
            stripped = line.strip()
            if stripped.startswith("-- QUERY"):
                title = stripped.lstrip("- ").strip()
            if not stripped.startswith("--") and stripped:
                body_lines.append(line)
        body = "\n".join(body_lines).strip()
        if body:
            statements.append((title, body))
    return statements


def _json_safe(value):
    if isinstance(value, (datetime,)):
        return value.isoformat()
    return value


def execute_queries(
    spark: SparkSession,
    lake_path: str = LAKE_PATH,
    sql_path: Path = QUERIES_PATH,
    write_report: bool = True,
) -> Dict[str, List[dict]]:
    """Register Gold/Alerts views, run all queries in queries.sql, and return results."""
    gold_path = Path(lake_path) / "gold"
    if not (gold_path / ".hoodie").exists():
        gold_path = gold_path / "indicators"
    if not (gold_path / ".hoodie").exists():
        raise FileNotFoundError(f"No Gold Hudi table found under {lake_path}/gold")

    gold_df = spark.read.format("hudi").load(str(gold_path))
    gold_df.createOrReplaceTempView("gold")

    alerts_path = Path(lake_path) / "gold" / "alerts"
    if (alerts_path / ".hoodie").exists():
        alerts_df = spark.read.format("hudi").load(str(alerts_path))
    elif "is_anomaly" in gold_df.columns:
        alerts_df = gold_df.filter("is_anomaly = true")
    else:
        alerts_df = gold_df.limit(0)
    alerts_df.createOrReplaceTempView("alerts")

    sql_text = sql_path.read_text(encoding="utf-8")
    statements = parse_sql_statements(sql_text)

    results: Dict[str, List[dict]] = {}
    for idx, (title, stmt) in enumerate(statements, start=1):
        label = title if title != "Query" else f"Query {idx}"
        print(f"\n=== {label} ===")
        res_df = spark.sql(stmt)
        res_df.show(truncate=False)
        rows = [
            {k: _json_safe(v) for k, v in row.asDict().items()}
            for row in res_df.collect()
        ]
        results[label] = rows

    if write_report:
        reports_dir = Path(lake_path) / "reports"
        reports_dir.mkdir(parents=True, exist_ok=True)
        out_file = reports_dir / "sql_analytics_latest.json"
        payload = {
            "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "results": results,
        }
        out_file.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        print(f"[run_queries] Saved SQL analytics snapshot -> {out_file}")

    return results


def main() -> None:
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    try:
        execute_queries(spark, lake_path=LAKE_PATH)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

