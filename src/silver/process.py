
"""
Silver: process every new Bronze batch in arrival order.

For each batch:
1. Clean and validate the records.
2. Write failed records to quarantine.
3. Remove duplicate records.
4. Merge valid records into the Silver table.
5. Update the watermark after everything succeeds.

The watermark is updated last so that a failed batch can be
processed again safely. Quarantine writes and version-based MERGE
help prevent duplicate results during reprocessing.
"""

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.common.audit import audit_step
from src.common.config import table_path
from src.common.watermark import get_watermark, set_watermark
from src.silver.dq import load_reference_keys, validate, write_quarantine


def dedupe_latest(
    df: DataFrame,
    keys: list[str],
    version_col: str
) -> DataFrame:
    """Keep the newest record for each primary key."""

    # Group records by their primary key and sort each group by newest version.
    newest_first = Window.partitionBy(*keys).orderBy(
        F.col(version_col).desc()
    )

    # Number the records within each group, keep the newest one
    # and remove the temporary row number column.
    return (
        df.withColumn("_rn", F.row_number().over(newest_first))
          .filter(F.col("_rn") == 1)
          .drop("_rn")
    )


def merge_into_silver(
    spark: SparkSession,
    cfg: dict,
    dataset: str,
    ds: dict,
    updates: DataFrame
) -> dict:
    """Insert new records and update existing ones when a newer version arrives."""

    path = table_path(cfg, "silver", dataset)

    # Create an empty Silver Delta table on the first run.
    # This allows us to use the same MERGE logic for every batch.
    if not DeltaTable.isDeltaTable(spark, path):
        (
            updates.limit(0)
            .write.format("delta")
            .option("delta.enableChangeDataFeed", "true")
            .save(path)
        )

    # Build the matching condition using the configured primary key columns.
    on = " AND ".join(
        f"t.{k} = s.{k}" for k in ds["primary_key"]
    )

    # Get the column used to decide which record is newer.
    version = ds["version_column"]

    # Merge the incoming records into the Silver table.
    # Update an existing record only when the incoming version is newer.
    # Insert records that do not already exist in Silver.
    (
        DeltaTable.forPath(spark, path)
        .alias("t")
        .merge(updates.alias("s"), on)
        .whenMatchedUpdateAll(
            condition=f"s.{version} > t.{version}"
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    # Read the metrics from the latest Delta transaction to see
    # how many records were inserted and updated.
    metrics = (
        DeltaTable.forPath(spark, path)
        .history(1)
        .first()
        .operationMetrics
    )

    return {
        k: int(metrics[k])
        for k in (
            "numSourceRows",
            "numTargetRowsInserted",
            "numTargetRowsUpdated"
        )
    }


def process_batch(
    spark: SparkSession,
    cfg: dict,
    datasets: dict,
    dataset: str,
    batch_id: str,
    bronze_batch: DataFrame,
    run_id: str
) -> None:
    """Validate, deduplicate and merge one Bronze batch into Silver."""

    # Get the configuration for the dataset being processed.
    ds = datasets[dataset]

    # Start an audit entry so we can track this batch's processing.
    with audit_step(
        spark, cfg, run_id, batch_id, dataset, "silver"
    ) as step:

        # Count the records received from Bronze.
        step["rows_in"] = bronze_batch.count()

        # Load the reference data needed for validation and split
        # the incoming records into valid and quarantined DataFrames.
        valid, quarantine = validate(
            bronze_batch,
            ds,
            load_reference_keys(spark, cfg, ds, batch_id)
        )

        # Save failed records separately, keeping their original values
        # and the reasons why they failed validation.
        write_quarantine(cfg, dataset, quarantine, batch_id)
        step["rows_quarantined"] = quarantine.count()

        # Remove duplicate records and keep the latest version
        # for each primary key before merging into Silver.
        latest = dedupe_latest(
            valid,
            ds["primary_key"],
            ds["version_column"]
        )

        # Insert new records and update existing records when
        # the incoming version is newer.
        m = merge_into_silver(
            spark, cfg, dataset, ds, latest
        )

        # Record how many deduplicated records were sent to MERGE.
        step["rows_out"] = m["numSourceRows"]

        # Calculate how many valid records were removed as duplicates.
        dupes = (
            step["rows_in"]
            - step["rows_quarantined"]
            - step["rows_out"]
        )

        # Print a summary of what happened during this batch.
        print(
            f"[silver] {dataset} {batch_id}: "
            f"{step['rows_in']} in, "
            f"{step['rows_quarantined']} quarantined, "
            f"{dupes} duplicates removed, "
            f"{step['rows_out']} merged -> "
            f"{m['numTargetRowsInserted']} inserted, "
            f"{m['numTargetRowsUpdated']} updated, "
            f"{step['rows_out'] - m['numTargetRowsInserted'] - m['numTargetRowsUpdated']} "
            f"ignored (not newer)"
        )


def run_incremental(
    spark: SparkSession,
    cfg: dict,
    datasets: dict,
    dataset: str,
    run_id: str
) -> list[str]:
    """Process all Bronze batches that arrived after the last Silver watermark."""

    # Read the Bronze Delta table for the selected dataset.
    bronze = spark.read.format("delta").load(
        table_path(cfg, "bronze", dataset)
    )

    # Get the last successfully processed ingestion timestamp for Silver.
    watermark = get_watermark(
        spark, cfg, dataset, "silver"
    )

    # Only consider records that arrived after the last processed timestamp.
    # If no watermark exists, process all available Bronze records.
    if watermark is not None:
        bronze = bronze.filter(
            F.col("_ingest_ts") > F.timestamp_micros(F.lit(watermark))
        )

    # Group the new records by batch and get each batch's ingestion timestamp.
    # Sort the batches from oldest to newest so they are processed in order.
    # Collect only the small batch summary to the driver.
    new_batches = (
        bronze.groupBy("_batch_id")
        .agg(
            F.max(
                F.unix_micros("_ingest_ts")
            ).alias("micros")
        )
        .orderBy("micros")
        .collect()
    )

    # If there are no new batches, record a skipped run and stop here.
    if not new_batches:
        with audit_step(
            spark, cfg, run_id, None, dataset, "silver"
        ) as step:
            step["status"] = "SKIPPED"

        print(
            f"[silver] {dataset}: nothing new in Bronze since the last run"
        )
        return []

    # Process each new batch separately, starting with the oldest one.
    for b in new_batches:

        # Filter the Bronze DataFrame to get only the current batch.
        # Complete validation, quarantine and MERGE before moving on.
        process_batch(
            spark,
            cfg,
            datasets,
            dataset,
            b._batch_id,
            bronze.filter(F.col("_batch_id") == b._batch_id),
            run_id
        )

        # Move the watermark only after the batch has been processed
        # successfully. If processing fails, the watermark stays unchanged
        # and the batch can be picked up again on the next run.
        set_watermark(
            spark,
            cfg,
            dataset,
            "silver",
            b.micros,
            b._batch_id,
            run_id
        )

    # Return the IDs of all batches processed during this run.
    return [b._batch_id for b in new_batches]
