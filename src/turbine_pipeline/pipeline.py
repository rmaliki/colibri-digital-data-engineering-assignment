"""Framework-agnostic composition of the medallion stages.

The Declarative Pipeline files in ``src/pipelines`` are the *deployment* wrapper
(Auto Loader + ``@dlt.table`` decorators). This module expresses the same logical
flow as plain functions so the end-to-end behaviour can be exercised locally --
by the integration tests and the ``scripts/run_local.py`` demo -- without a
Databricks runtime.
"""
from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame

from turbine_pipeline.config import DEFAULT_CONFIG, PipelineConfig
from turbine_pipeline.dq import DQRule, split_quarantine
from turbine_pipeline.transforms import (
    add_ingestion_metadata,
    cast_to_typed,
    daily_summary_stats,
    deduplicate,
    flag_anomalies,
    impute_missing_power,
    with_period,
)


@dataclass
class MedallionResult:
    bronze: DataFrame
    silver_clean: DataFrame
    silver_quarantine: DataFrame
    gold_stats: DataFrame
    gold_anomalies: DataFrame


def run_bronze(raw_df: DataFrame) -> DataFrame:
    return add_ingestion_metadata(raw_df)


def run_silver(
    bronze_df: DataFrame,
    rules: list[DQRule],
    config: PipelineConfig = DEFAULT_CONFIG,
) -> tuple[DataFrame, DataFrame]:
    typed = deduplicate(cast_to_typed(bronze_df))
    clean, quarantine = split_quarantine(typed, rules)
    clean = impute_missing_power(with_period(clean, config))
    return clean, quarantine


def run_gold(
    clean_df: DataFrame, config: PipelineConfig = DEFAULT_CONFIG
) -> tuple[DataFrame, DataFrame]:
    return daily_summary_stats(clean_df, config), flag_anomalies(clean_df, config)


def run_pipeline(
    raw_df: DataFrame,
    rules: list[DQRule],
    config: PipelineConfig = DEFAULT_CONFIG,
) -> MedallionResult:
    bronze = run_bronze(raw_df)
    clean, quarantine = run_silver(bronze, rules, config)
    stats, anomalies = run_gold(clean, config)
    return MedallionResult(bronze, clean, quarantine, stats, anomalies)
