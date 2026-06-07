"""Run the whole medallion pipeline locally against the sample CSVs.

This is a convenience/demo entry point (not the deployment path) that proves the
shared transformation logic end-to-end without a Databricks workspace:

    python scripts/run_local.py

It prints the gold summary statistics and any detected anomalies, and writes the
gold tables to ``output/`` as Parquet.
"""
import glob
import os
import sys

SRC = os.path.join(os.path.dirname(__file__), "..", "src")
sys.path.insert(0, os.path.abspath(SRC))

from pyspark.sql import SparkSession  # noqa: E402

from turbine_pipeline.dq import load_rules  # noqa: E402
from turbine_pipeline.pipeline import run_pipeline  # noqa: E402
from turbine_pipeline.schema import RAW_SCHEMA  # noqa: E402

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))


def main() -> None:
    spark = (
        SparkSession.builder.master("local[*]")
        .appName("turbine-pipeline-local")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    raw = (
        spark.read.option("header", "true")
        .schema(RAW_SCHEMA)
        .csv(glob.glob(os.path.join(ROOT, "data", "data_group_*.csv")))
    )
    rules = load_rules(os.path.join(ROOT, "conf", "dq_rules.csv"))
    result = run_pipeline(raw, rules)

    print(f"\nClean readings:      {result.silver_clean.count():>8,}")
    print(f"Quarantined readings:{result.silver_quarantine.count():>8,}")
    print(f"Anomalous readings:  {result.gold_anomalies.count():>8,}\n")

    print("=== Gold: per-turbine daily stats (sample) ===")
    result.gold_stats.show(10, truncate=False)
    print("=== Gold: anomalies (sample) ===")
    result.gold_anomalies.show(10, truncate=False)

    out = os.path.join(ROOT, "output")
    result.gold_stats.write.mode("overwrite").parquet(f"{out}/gold_turbine_daily_stats")
    result.gold_anomalies.write.mode("overwrite").parquet(f"{out}/gold_turbine_anomalies")
    print(f"\nGold tables written to {out}/")
    spark.stop()


if __name__ == "__main__":
    main()
