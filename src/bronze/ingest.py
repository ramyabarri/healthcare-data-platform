#main responsibility is to take raw healthcare data from the Landing Zone, read it into a Spark DataFrame, 
#add ingestion metadata, check whether the batch was already loaded, and write the data into the Bronze layer.

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from src.common.audit import audit_step
from src.common.config import table_path


def all_string_schema(ds: dict) -> StructType:
    # Read all incoming columns as strings to preserve the raw values.
    return StructType([StructField(col, StringType()) for col in ds["schema"]])


def read_landing(spark: SparkSession, cfg: dict, ds: dict, batch_id: str) -> DataFrame:
    # Build the source path using the dataset folder and batch ID.
    path = f"{cfg['paths']['landing']}/{ds['source']['dir']}/{batch_id}"

    # Read the source files using the configured format and schema.
    return (
        spark.read.format(ds["source"]["format"])
        .options(**ds["source"]["options"])
        .schema(all_string_schema(ds))
        .load(path)
    )


def add_ingestion_metadata(df: DataFrame, batch_id: str) -> DataFrame:
    # Add columns to track when the data was loaded, its source file and batch.
    return (
        df.withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_batch_id", F.lit(batch_id))
    )


def batch_already_loaded(spark: SparkSession, path: str, batch_id: str) -> bool:
    # If the Bronze table doesn't exist, this must be the first load.
    if not DeltaTable.isDeltaTable(spark, path):
        return False

    # Check whether the current batch is already present in Bronze.
    bronze = spark.read.format("delta").load(path)
    return not bronze.filter(F.col("_batch_id") == batch_id).isEmpty()


def ingest(spark: SparkSession, cfg: dict, datasets: dict, dataset: str,
           batch_id: str, run_id: str) -> None:

    # Get the configuration and Bronze storage path for this dataset.
    ds = datasets[dataset]
    target = table_path(cfg, "bronze", dataset)

    # Track the execution details of this ingestion step.
    with audit_step(spark, cfg, run_id, batch_id, dataset, "bronze") as step:

        # Skip the batch if it has already been loaded.
        if batch_already_loaded(spark, target, batch_id):
            step["status"] = "SKIPPED"
            print(f"[bronze] {dataset} {batch_id}: already loaded, skipped")
            return

        # Read the raw data and add ingestion metadata.
        df = add_ingestion_metadata(read_landing(spark, cfg, ds, batch_id), batch_id)

        # Count the records before writing them into Bronze.
        step["rows_in"] = df.count()

        # Append the new records to the Bronze Delta table.
        df.write.format("delta").mode("append").save(target)

        # Count the records from this batch after the write.
        step["rows_out"] = (spark.read.format("delta").load(target)
                            .filter(F.col("_batch_id") == batch_id).count())

        # Print a summary of the ingestion.
        print(f"[bronze] {dataset} {batch_id}: {step['rows_in']} read, {step['rows_out']} written")
