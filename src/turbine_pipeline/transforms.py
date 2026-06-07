"""Pure DataFrame transformations shared by every medallion stage.

Each function takes a DataFrame and returns a new one with no side effects, which
keeps them trivially unit-testable and reusable from the Declarative Pipeline.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from turbine_pipeline import schema as S
from turbine_pipeline.config import DEFAULT_CONFIG, PipelineConfig


def add_ingestion_metadata(df: DataFrame) -> DataFrame:
    """Bronze: stamp lineage columns onto the raw append-only feed."""
    return df.withColumn("_ingested_at", F.current_timestamp())


def cast_to_typed(df: DataFrame) -> DataFrame:
    """Cast the all-string raw frame to the typed silver schema.

    Uses ``to_timestamp``/``cast`` so unparseable values become NULL (and are
    then caught by the DQ rules) instead of throwing and failing the batch.
    """
    return (
        df.withColumn(S.TIMESTAMP, F.to_timestamp(S.TIMESTAMP))
        .withColumn(S.TURBINE_ID, F.col(S.TURBINE_ID).cast("int"))
        .withColumn(S.WIND_SPEED, F.col(S.WIND_SPEED).cast("double"))
        .withColumn(S.WIND_DIRECTION, F.col(S.WIND_DIRECTION).cast("double"))
        .withColumn(S.POWER_OUTPUT, F.col(S.POWER_OUTPUT).cast("double"))
    )


def deduplicate(df: DataFrame) -> DataFrame:
    """Drop exact duplicate (turbine, timestamp) readings from re-delivered files.

    Daily CSVs can overlap on re-ingestion; we keep one row per turbine/timestamp.
    """
    window = Window.partitionBy(S.TURBINE_ID, S.TIMESTAMP).orderBy(
        F.col("_ingested_at").desc_nulls_last()
    )
    return (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def with_period(df: DataFrame, config: PipelineConfig = DEFAULT_CONFIG) -> DataFrame:
    """Add a ``period`` column used to window stats/anomalies (24h by default)."""
    if config.period == "day":
        return df.withColumn("period", F.to_date(S.TIMESTAMP))
    if config.period == "hour":
        return df.withColumn("period", F.date_trunc("hour", F.col(S.TIMESTAMP)))
    raise ValueError(f"Unsupported period: {config.period}")


def impute_missing_power(df: DataFrame) -> DataFrame:
    """Impute missing power readings (sensor drop-outs) per turbine and period.

    A null ``power_output`` is filled with the mean of that turbine's other
    readings in the same period; if that period has no surviving readings, it
    falls back to the turbine's overall mean. An ``is_imputed`` flag is preserved
    so downstream consumers can exclude imputed values. Requires a ``period`` col.

    Outliers are quarantined upstream, so the mean here is computed over already
    physically-plausible values and is a sound point estimate.
    """
    period_mean = F.avg(S.POWER_OUTPUT).over(
        Window.partitionBy(S.TURBINE_ID, "period")
    )
    turbine_mean = F.avg(S.POWER_OUTPUT).over(Window.partitionBy(S.TURBINE_ID))
    return (
        df.withColumn("is_imputed", F.col(S.POWER_OUTPUT).isNull())
        .withColumn(
            S.POWER_OUTPUT,
            F.coalesce(F.col(S.POWER_OUTPUT), period_mean, turbine_mean),
        )
    )


def daily_summary_stats(
    df: DataFrame, config: PipelineConfig = DEFAULT_CONFIG
) -> DataFrame:
    """Gold: min / max / average (and stddev, count) power per turbine per period."""
    return (
        df.groupBy(S.TURBINE_ID, "period")
        .agg(
            F.min(S.POWER_OUTPUT).alias("min_power_output"),
            F.max(S.POWER_OUTPUT).alias("max_power_output"),
            F.round(F.avg(S.POWER_OUTPUT), 4).alias("avg_power_output"),
            F.round(F.stddev_pop(S.POWER_OUTPUT), 4).alias("stddev_power_output"),
            F.count(S.POWER_OUTPUT).alias("reading_count"),
            F.sum(F.col("is_imputed").cast("int")).alias("imputed_count"),
        )
        .orderBy(S.TURBINE_ID, "period")
    )


def flag_anomalies(
    df: DataFrame, config: PipelineConfig = DEFAULT_CONFIG
) -> DataFrame:
    """Gold: readings outside mean +/- ``sigma`` stddev of their turbine/period.

    For each turbine and period we compute the mean and (population) stddev of its
    power output, then return only the readings whose output deviates by more than
    ``config.anomaly_sigma`` standard deviations -- the turbines/timestamps that
    "significantly deviated from their expected power output". A ``z_score`` and
    the bounds are included for context.
    """
    w = Window.partitionBy(S.TURBINE_ID, "period")
    enriched = (
        df.withColumn("period_mean", F.avg(S.POWER_OUTPUT).over(w))
        .withColumn("period_stddev", F.stddev_pop(S.POWER_OUTPUT).over(w))
        .withColumn("period_count", F.count(S.POWER_OUTPUT).over(w))
    )
    lower = F.col("period_mean") - config.anomaly_sigma * F.col("period_stddev")
    upper = F.col("period_mean") + config.anomaly_sigma * F.col("period_stddev")
    z = F.when(
        F.col("period_stddev") > 0,
        (F.col(S.POWER_OUTPUT) - F.col("period_mean")) / F.col("period_stddev"),
    ).otherwise(F.lit(0.0))

    return (
        enriched.withColumn("lower_bound", F.round(lower, 4))
        .withColumn("upper_bound", F.round(upper, 4))
        .withColumn("z_score", F.round(z, 4))
        .filter(F.col("period_count") >= config.min_readings_for_anomaly)
        .filter(F.col("period_stddev") > 0)
        .filter(F.abs(F.col("z_score")) > config.anomaly_sigma)
        .select(
            S.TURBINE_ID,
            "period",
            S.TIMESTAMP,
            S.POWER_OUTPUT,
            F.round("period_mean", 4).alias("period_mean"),
            F.round("period_stddev", 4).alias("period_stddev"),
            "lower_bound",
            "upper_bound",
            "z_score",
            "is_imputed",
        )
        .orderBy(S.TURBINE_ID, "period", S.TIMESTAMP)
    )
