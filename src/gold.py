"""Gold layer -- business-ready aggregates for analytics and reporting.

* ``gold_turbine_daily_stats`` -- min / max / average power per turbine per period.
* ``gold_turbine_anomalies``   -- readings beyond 2 standard deviations from the
  turbine's own mean for the period (the "significantly deviated" turbines).

These tables back the Lakeview dashboard under ``dashboards/``.
"""
import dlt

from turbine_pipeline.config import DEFAULT_CONFIG
from turbine_pipeline.transforms import daily_summary_stats, flag_anomalies


@dlt.table(
    name="gold_turbine_daily_stats",
    comment="Per-turbine, per-period min/max/avg/stddev power output.",
    table_properties={"quality": "gold"},
)
def gold_turbine_daily_stats():
    return daily_summary_stats(dlt.read("silver_turbine_clean"), DEFAULT_CONFIG)


@dlt.table(
    name="gold_turbine_anomalies",
    comment="Readings outside 2 standard deviations of the turbine/period mean.",
    table_properties={"quality": "gold"},
)
def gold_turbine_anomalies():
    return flag_anomalies(dlt.read("silver_turbine_clean"), DEFAULT_CONFIG)
