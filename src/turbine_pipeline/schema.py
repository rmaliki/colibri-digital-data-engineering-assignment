"""Explicit schema for the raw turbine feed.

Autoloader is configured with this schema rather than inferring it, so that an
unexpected change in the incoming CSV shape fails loudly instead of silently
drifting (a common source of production data incidents).
"""
from __future__ import annotations

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Column names kept in one place so transforms never hard-code string literals.
TIMESTAMP = "timestamp"
TURBINE_ID = "turbine_id"
WIND_SPEED = "wind_speed"
WIND_DIRECTION = "wind_direction"
POWER_OUTPUT = "power_output"

# The raw file is read as strings first (CSV has no real types) and cast in the
# bronze->silver step, which lets malformed values be quarantined rather than
# dropped by Spark's permissive/failfast CSV parser.
RAW_SCHEMA = StructType(
    [
        StructField(TIMESTAMP, StringType(), True),
        StructField(TURBINE_ID, StringType(), True),
        StructField(WIND_SPEED, StringType(), True),
        StructField(WIND_DIRECTION, StringType(), True),
        StructField(POWER_OUTPUT, StringType(), True),
    ]
)

# Target typed schema used after casting in silver.
TYPED_SCHEMA = StructType(
    [
        StructField(TIMESTAMP, TimestampType(), True),
        StructField(TURBINE_ID, IntegerType(), True),
        StructField(WIND_SPEED, DoubleType(), True),
        StructField(WIND_DIRECTION, DoubleType(), True),
        StructField(POWER_OUTPUT, DoubleType(), True),
    ]
)
