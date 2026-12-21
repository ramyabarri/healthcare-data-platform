
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.config import table_path


# Define the columns and data types for the watermark table.
WATERMARK_SCHEMA = (
    "dataset string, layer string, watermark_micros long, "
    "batch_id string, run_id string, updated_ts timestamp"
)


def get_watermark(spark: SparkSession, cfg: dict, dataset: str, layer: str) -> int | None:
    # Get the storage path of the watermark table.
    path = table_path(cfg, "control", "watermarks")

    # If the watermark table doesn't exist yet, return None.
    if not DeltaTable.isDeltaTable(spark, path):
        return None

    # Find the last saved watermark for the given dataset and layer.
    row = (spark.read.format("delta").load(path)
           .filter((F.col("dataset") == dataset) & (F.col("layer") == layer))
           .first())

    # Return the saved timestamp, or None if no matching record exists.
    return row.watermark_micros if row else None


def set_watermark(spark: SparkSession, cfg: dict, dataset: str, layer: str,
                  micros: int, batch_id: str, run_id: str) -> None:

    # Get the storage path of the watermark table.
    path = table_path(cfg, "control", "watermarks")

    # Create a new watermark record with the latest processing details.
    new = spark.createDataFrame(
        [(dataset, layer, micros, batch_id, run_id, datetime.now(timezone.utc))],
        WATERMARK_SCHEMA
    )

    # If the watermark table doesn't exist, create it with the new record.
    if not DeltaTable.isDeltaTable(spark, path):
        new.write.format("delta").save(path)
        return

    # Update the existing watermark or insert a new record if no match is found.
    (DeltaTable.forPath(spark, path).alias("t")
        .merge(new.alias("s"), "t.dataset = s.dataset AND t.layer = s.layer")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())
