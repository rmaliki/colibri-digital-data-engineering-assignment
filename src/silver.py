"""Silver layer -- typed, de-duplicated, quality-checked and imputed.

The bronze feed is cast to real types, de-duplicated, then split by the CSV-driven
DQ rule engine:

* rows passing every rule -> ``silver_turbine_clean`` (missing power readings are
  imputed per turbine/period and flagged);
* rows failing any rule    -> ``silver_turbine_quarantine`` (tagged with the
  broken rule names for later inspection).

This satisfies the brief's "remove or impute" requirement: physically impossible
values are quarantined (removed from the clean stream) while genuine sensor
drop-outs (nulls) are imputed.
"""
import dlt

from turbine_pipeline.config import DEFAULT_CONFIG
from turbine_pipeline.dq import load_rules, split_quarantine
from turbine_pipeline.transforms import (
    cast_to_typed,
    deduplicate,
    impute_missing_power,
    with_period,
)

DQ_RULES_PATH = spark.conf.get("turbine.dq_rules_path")  # noqa: F821
_RULES = load_rules(DQ_RULES_PATH)


@dlt.view(name="_silver_typed")
def _silver_typed():
    # Read the incrementally-ingested bronze table as a batch snapshot: the
    # curated layers de-duplicate and impute using full-partition window
    # functions, which require batch (not streaming) semantics.
    df = dlt.read("bronze_turbine_raw")
    return deduplicate(cast_to_typed(df))


@dlt.table(
    name="silver_turbine_clean",
    comment="Validated, de-duplicated turbine readings with imputed power output.",
    table_properties={"quality": "silver"},
)
def silver_turbine_clean():
    clean, _ = split_quarantine(dlt.read("_silver_typed"), _RULES)
    return impute_missing_power(with_period(clean, DEFAULT_CONFIG))


@dlt.table(
    name="silver_turbine_quarantine",
    comment="Readings that failed one or more DQ rules, tagged with the failures.",
    table_properties={"quality": "silver"},
)
def silver_turbine_quarantine():
    _, quarantined = split_quarantine(dlt.read("_silver_typed"), _RULES)
    return quarantined
