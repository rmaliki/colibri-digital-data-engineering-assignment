"""Bronze layer -- raw, append-only ingestion via Auto Loader.

Auto Loader (``cloudFiles``) incrementally and idempotently picks up new daily
CSVs as they land in the source volume, using a *declared* schema (see
``turbine_pipeline.schema.RAW_SCHEMA``) so schema drift is detected rather than
inferred away. No cleaning happens here: bronze is an immutable record of exactly
what arrived, with lineage columns added.
"""
import dlt
from pyspark.sql import functions as F

from turbine_pipeline import schema as S
from turbine_pipeline.transforms import add_ingestion_metadata

# Source path is injected as a pipeline configuration value by the bundle.
SOURCE_PATH = spark.conf.get("turbine.source_path")  # noqa: F821


@dlt.table(
    name="bronze_turbine_raw",
    comment="Raw turbine readings ingested from daily CSV drops via Auto Loader.",
    table_properties={"quality": "bronze"},
)
def bronze_turbine_raw():
    raw = (
        spark.readStream.format("cloudFiles")  # noqa: F821
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.schemaLocation", f"{SOURCE_PATH}/_schema")
        .schema(S.RAW_SCHEMA)
        .load(SOURCE_PATH)
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )
    return add_ingestion_metadata(raw)
