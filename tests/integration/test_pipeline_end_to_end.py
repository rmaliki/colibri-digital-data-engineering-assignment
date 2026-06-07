"""End-to-end integration test: raw CSV -> bronze -> silver -> gold.

Reads a real CSV from disk (as the deployed Auto Loader stage would), injects a
missing value and an outlier, then asserts the behaviour of every stage:
quarantine routing, imputation, summary statistics and anomaly detection.
"""
import os

import pytest
from pyspark.sql import functions as F

from turbine_pipeline import schema as S
from turbine_pipeline.config import PipelineConfig
from turbine_pipeline.dq import load_rules
from turbine_pipeline.pipeline import run_pipeline
from turbine_pipeline.schema import RAW_SCHEMA

pytestmark = pytest.mark.integration

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
DATA = os.path.join(ROOT, "data", "data_group_1.csv")
CONF = os.path.join(ROOT, "conf", "dq_rules.csv")


def _read_raw(spark):
    # All-string read, mirroring the bronze Auto Loader configuration.
    return (
        spark.read.option("header", "true")
        .schema(RAW_SCHEMA)
        .csv(DATA)
    )


def test_clean_data_flows_through_to_gold(spark):
    rules = load_rules(CONF)
    result = run_pipeline(_read_raw(spark), rules, PipelineConfig())

    # The sample file is pristine -> nothing quarantined, 5 turbines, 31 days.
    assert result.silver_quarantine.count() == 0
    assert result.silver_clean.select(S.TURBINE_ID).distinct().count() == 5
    assert result.gold_stats.select("period").distinct().count() == 31

    # Every stats row is internally consistent.
    bad = result.gold_stats.filter(
        (F.col("min_power_output") > F.col("avg_power_output"))
        | (F.col("avg_power_output") > F.col("max_power_output"))
    )
    assert bad.count() == 0


def test_outlier_is_quarantined_and_missing_value_imputed(spark):
    rules = load_rules(CONF)
    raw = _read_raw(spark)

    # Inject one physically-impossible outlier (power 999) and one missing value.
    dirty = raw.union(
        spark.createDataFrame(
            [
                ("2022-04-01 00:00:00", "1", "12.0", "180", "999.0"),  # outlier
                ("2022-04-01 01:00:00", "1", "12.0", "180", None),  # sensor drop-out
            ],
            schema=RAW_SCHEMA,
        )
    )

    result = run_pipeline(dirty, rules, PipelineConfig())

    # The 999 MW reading is quarantined with the power range rule.
    q = result.silver_quarantine.collect()
    assert len(q) == 1
    assert "power_output_in_range" in q[0].dq_failures

    # The null reading survives into the clean table and is imputed (flagged).
    imputed = result.silver_clean.filter(F.col("is_imputed")).collect()
    assert len(imputed) == 1
    assert imputed[0].power_output is not None


def test_known_anomaly_is_flagged(spark):
    rules = load_rules(CONF)
    raw = _read_raw(spark)

    # A full day of turbine 1 readings plus one extreme spike on that day.
    spike_day = [
        (f"2022-05-01 {h:02d}:00:00", "1", "12.0", "180", "3.0") for h in range(23)
    ]
    spike_day.append(("2022-05-01 23:00:00", "1", "12.0", "180", "9.5"))
    dirty = raw.union(spark.createDataFrame(spike_day, schema=RAW_SCHEMA))

    result = run_pipeline(dirty, rules, PipelineConfig(anomaly_sigma=2.0))
    anomalies = result.gold_anomalies.filter(
        (F.col("turbine_id") == 1) & (F.col("power_output") == 9.5)
    )
    assert anomalies.count() == 1
    assert abs(anomalies.collect()[0].z_score) > 2.0
