# Databricks notebook source
# MAGIC %md
# MAGIC Loads raw CSV batches from the landing volume into Bronze Delta tables (all columns as string, plus _ingest_ts, _batch_id, _source_file). Skips batches already loaded.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

LANDING = "/Volumes/workspace/hdp/landing"

DATASETS = {
    "members": {"format": "csv", "columns": [
        "member_id", "first_name", "last_name", "date_of_birth", "gender",
        "city", "state", "zip_code", "last_updated_ts"]},
    "providers": {"format": "csv", "columns": [
        "provider_id", "npi", "provider_name", "specialty", "city", "state",
        "last_updated_ts"]},
    "claims": {"format": "json", "columns": [
        "claim_id", "member_id", "provider_id", "policy_id", "service_date",
        "submitted_date", "diagnosis_code", "procedure_code", "billed_amount",
        "paid_amount", "status", "denial_reason", "last_updated_ts"]},
}

def load_bronze(dataset, batch):
    info = DATASETS[dataset]
    table = f"workspace.hdp.bronze_{dataset}"
    if spark.catalog.tableExists(table) and spark.table(table).filter(F.col("_batch_id") == batch).count() > 0:
        print(f"[bronze] {dataset} {batch}: already loaded, skipped")
        return
    schema = StructType([StructField(c, StringType()) for c in info["columns"]])
    df = (spark.read.format(info["format"]).option("header", "true").schema(schema)
          .load(f"{LANDING}/{dataset}/{batch}/"))
    df = (df.withColumn("_ingest_ts", F.current_timestamp())
            .withColumn("_batch_id", F.lit(batch))
            .withColumn("_source_file", F.col("_metadata.file_path")))
    df.write.mode("append").saveAsTable(table)
    print(f"[bronze] {dataset} {batch}: {df.count()} rows loaded")

# Find the batch folders automatically instead of typing them
for dataset in DATASETS:
    batches = sorted(f.name.strip("/") for f in dbutils.fs.ls(f"{LANDING}/{dataset}/"))
    for batch in batches:
        load_bronze(dataset, batch)
