"""Unit tests for the individual DataFrame transformations."""
from datetime import datetime

import pytest

from turbine_pipeline.config import PipelineConfig
from turbine_pipeline.transforms import (
    cast_to_typed,
    daily_summary_stats,
    deduplicate,
    flag_anomalies,
    impute_missing_power,
    with_period,
)

pytestmark = pytest.mark.unit


def _raw(spark, rows):
    return spark.createDataFrame(
        rows,
        ["timestamp", "turbine_id", "wind_speed", "wind_direction", "power_output"],
    )


def test_cast_to_typed_parses_and_nulls_bad_values(spark):
    df = _raw(
        spark,
        [
            ("2022-03-01 00:00:00", "1", "11.8", "169", "2.7"),
            ("not-a-date", "x", "y", "z", "w"),  # unparseable -> NULLs
        ],
    )
    out = {f.name: f.dataType.simpleString() for f in cast_to_typed(df).schema}
    assert out["timestamp"] == "timestamp"
    assert out["turbine_id"] == "int"
    assert out["power_output"] == "double"
    bad = cast_to_typed(df).filter("turbine_id IS NULL").collect()
    assert len(bad) == 1  # the junk row casts to all-NULL rather than throwing


def test_deduplicate_keeps_one_row_per_turbine_timestamp(spark):
    ts = datetime(2022, 3, 1, 0, 0, 0)
    df = spark.createDataFrame(
        [(ts, 1, 2.7, datetime(2022, 3, 1, 6)), (ts, 1, 2.7, datetime(2022, 3, 2, 6))],
        ["timestamp", "turbine_id", "power_output", "_ingested_at"],
    )
    assert deduplicate(df).count() == 1


def test_impute_missing_power_fills_with_period_median(spark):
    rows = [
        (datetime(2022, 3, 1, 0), 1, 2.0),
        (datetime(2022, 3, 1, 1), 1, 4.0),
        (datetime(2022, 3, 1, 2), 1, None),  # -> median of {2,4} == 3
    ]
    df = with_period(
        spark.createDataFrame(rows, ["timestamp", "turbine_id", "power_output"])
    )
    out = {
        r.timestamp.hour: (r.power_output, r.is_imputed)
        for r in impute_missing_power(df).collect()
    }
    assert out[2][1] is True
    assert out[2][0] == 3.0
    assert out[0][1] is False


def test_daily_summary_stats_min_max_avg(spark):
    rows = [
        (datetime(2022, 3, 1, h), 1, float(p))
        for h, p in [(0, 2.0), (1, 4.0), (2, 3.0)]
    ]
    df = with_period(
        spark.createDataFrame(rows, ["timestamp", "turbine_id", "power_output"])
    ).withColumn("is_imputed", _false(spark))
    stat = daily_summary_stats(df).collect()[0]
    assert stat.min_power_output == 2.0
    assert stat.max_power_output == 4.0
    assert stat.avg_power_output == 3.0
    assert stat.reading_count == 3


def test_flag_anomalies_detects_outlier_beyond_2_sigma(spark):
    # 23 readings near 3.0 and one spike at 9.0 -> spike is the anomaly.
    rows = [(datetime(2022, 3, 1, h), 1, 3.0) for h in range(23)]
    rows.append((datetime(2022, 3, 1, 23), 1, 9.0))
    df = with_period(
        spark.createDataFrame(rows, ["timestamp", "turbine_id", "power_output"])
    ).withColumn("is_imputed", _false(spark))

    anomalies = flag_anomalies(df, PipelineConfig(anomaly_sigma=2.0)).collect()
    assert len(anomalies) == 1
    assert anomalies[0].power_output == 9.0
    assert abs(anomalies[0].z_score) > 2.0


def test_flag_anomalies_skips_sparse_periods(spark):
    # Only 3 readings -> below min_readings_for_anomaly, so nothing is flagged.
    rows = [(datetime(2022, 3, 1, h), 1, p) for h, p in [(0, 3.0), (1, 3.0), (2, 9.0)]]
    df = with_period(
        spark.createDataFrame(rows, ["timestamp", "turbine_id", "power_output"])
    ).withColumn("is_imputed", _false(spark))
    assert flag_anomalies(df, PipelineConfig(min_readings_for_anomaly=5)).count() == 0


def _false(spark):
    from pyspark.sql import functions as F

    return F.lit(False)
