# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from pyspark.sql import functions as F, Window

WM_TABLE = "workspace.hdp.control_watermarks"

# ================= watermark (the bookmark) =================
spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {WM_TABLE} (
    dataset STRING, layer STRING, watermark_micros BIGINT,
    batch_id STRING, updated_ts TIMESTAMP)""")

def get_watermark(dataset):
    row = spark.sql(f"""SELECT watermark_micros FROM {WM_TABLE}
                        WHERE dataset = '{dataset}' AND layer = 'silver'""").first()
    return row.watermark_micros if row else None

def set_watermark(dataset, micros, batch):
    spark.sql(f"""
      MERGE INTO {WM_TABLE} t
      USING (SELECT '{dataset}' AS dataset, 'silver' AS layer, {micros} AS watermark_micros,
                    '{batch}' AS batch_id, current_timestamp() AS updated_ts) s
      ON t.dataset = s.dataset AND t.layer = s.layer
      WHEN MATCHED THEN UPDATE SET *
      WHEN NOT MATCHED THEN INSERT *""")

# COMMAND ----------


def clean(df):
    for c in [c for c in df.columns if not c.startswith("_")]:
        df = df.withColumn(c, F.expr(f"NULLIF(TRIM({c}), '')"))
    return df

def split_valid(checked, casts, quarantine_table, batch):
    quarantine = checked.filter("size(dq_reasons) > 0")
    if spark.catalog.tableExists(quarantine_table):
        # replace only THIS batch's quarantine rows
        (quarantine.write.mode("overwrite")
            .option("replaceWhere", f"_batch_id = '{batch}'")
            .saveAsTable(quarantine_table))
    else:
        quarantine.write.saveAsTable(quarantine_table)
    valid = checked.filter("size(dq_reasons) = 0").drop("dq_reasons")
    for col, t in casts.items():
        valid = valid.withColumn(col, F.expr(f"TRY_CAST({col} AS {t})"))
    print(f"   {batch}: {quarantine.count()} quarantined, {valid.count()} valid")
    return valid

# COMMAND ----------

def npi_is_valid(col):
    digits = [F.expr(f"TRY_CAST(substring(concat('80840', {col}), {15 - i}, 1) AS INT)") for i in range(15)]
    terms = [d if i % 2 == 0 else F.when(d * 2 > 9, d * 2 - 9).otherwise(d * 2) for i, d in enumerate(digits)]
    total = terms[0]
    for t in terms[1:]:
        total = total + t
    return F.col(col).rlike("^[0-9]{10}$") & (total % 10 == 0)
def dedupe_latest(df, key):
    w = Window.partitionBy(key).orderBy(F.col("last_updated_ts").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
  
def merge_batch(valid, target, key, batch):
    if not spark.catalog.tableExists(target):
        valid.limit(0).write.saveAsTable(target)
        spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    dedupe_latest(valid, key).createOrReplaceTempView("updates")
    r = spark.sql(f"""
        MERGE INTO {target} t USING updates s ON t.{key} = s.{key}
        WHEN MATCHED AND s.last_updated_ts > t.last_updated_ts THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""").first()
    print(f"   {batch}: {r.num_inserted_rows} inserted, {r.num_updated_rows} updated")


# COMMAND ----------

# ================= the incremental driver =================
def process_dataset(dataset, key, check_fn, casts):
    print(f"[silver] {dataset}")
    bronze = spark.table(f"workspace.hdp.bronze_{dataset}")

    # 1. Read the bookmark and keep only newer Bronze rows
    wm = get_watermark(dataset)
    if wm is not None:
        bronze = bronze.filter(F.expr(f"unix_micros(_ingest_ts) > {wm}"))

    # 2.  Oldest first.
    new_batches = (bronze.groupBy("_batch_id")
                   .agg(F.expr("max(unix_micros(_ingest_ts))").alias("micros"))
                   .orderBy("micros").collect())
    if not new_batches:
        print("   nothing new since the last run")
        return

    # 3. Process each new batch, then move the bookmark (LAST)
    for b in new_batches:
        batch_df = bronze.filter(F.col("_batch_id") == b._batch_id)
        checked = check_fn(clean(batch_df))
        valid = split_valid(checked, casts, f"workspace.hdp.silver_{dataset}_quarantine", b._batch_id)
        merge_batch(valid, f"workspace.hdp.silver_{dataset}", key, b._batch_id)
        set_watermark(dataset, b.micros, b._batch_id)



# COMMAND ----------

# ================= DQ rules per dataset  =================
def check_members(df):
    return df.withColumn("dq_reasons", F.expr("""
      array_compact(array(
        CASE WHEN member_id IS NULL THEN 'member_id: is null' END,
        CASE WHEN last_updated_ts IS NULL THEN 'last_updated_ts: is null' END,
        CASE WHEN last_updated_ts IS NOT NULL AND TRY_CAST(last_updated_ts AS TIMESTAMP) IS NULL THEN 'last_updated_ts: not a valid timestamp' END,
        CASE WHEN date_of_birth IS NOT NULL AND TRY_CAST(date_of_birth AS DATE) IS NULL THEN 'date_of_birth: not a valid date' END,
        CASE WHEN gender IS NOT NULL AND gender NOT IN ('F','M','U') THEN 'gender: not an allowed value' END))"""))

def check_providers(df):
    return (df.withColumn("_npi_ok", npi_is_valid("npi"))
      .withColumn("dq_reasons", F.expr("""
      array_compact(array(
        CASE WHEN provider_id IS NULL THEN 'provider_id: is null' END,
        CASE WHEN npi IS NULL THEN 'npi: is null' END,
        CASE WHEN last_updated_ts IS NULL THEN 'last_updated_ts: is null' END,
        CASE WHEN last_updated_ts IS NOT NULL AND TRY_CAST(last_updated_ts AS TIMESTAMP) IS NULL THEN 'last_updated_ts: not a valid timestamp' END,
        CASE WHEN npi IS NOT NULL AND NOT _npi_ok THEN 'npi: not a valid NPI' END))"""))
      .drop("_npi_ok"))

def check_claims(df):
    df.withColumn("status", F.upper("status")).createOrReplaceTempView("claims_clean")
    return spark.sql("""
    SELECT c.*,
      array_compact(array(
        CASE WHEN c.claim_id IS NULL THEN 'claim_id: is null' END,
        CASE WHEN c.member_id IS NULL THEN 'member_id: is null' END,
        CASE WHEN c.provider_id IS NULL THEN 'provider_id: is null' END,
        CASE WHEN c.billed_amount IS NULL THEN 'billed_amount: is null' END,
        CASE WHEN c.status IS NULL THEN 'status: is null' END,
        CASE WHEN c.last_updated_ts IS NULL THEN 'last_updated_ts: is null' END,
        CASE WHEN c.service_date IS NOT NULL AND TRY_CAST(c.service_date AS DATE) IS NULL THEN 'service_date: not a valid date' END,
        CASE WHEN c.submitted_date IS NOT NULL AND TRY_CAST(c.submitted_date AS DATE) IS NULL THEN 'submitted_date: not a valid date' END,
        CASE WHEN c.billed_amount IS NOT NULL AND TRY_CAST(c.billed_amount AS DECIMAL(12,2)) IS NULL THEN 'billed_amount: not a valid number' END,
        CASE WHEN c.paid_amount IS NOT NULL AND TRY_CAST(c.paid_amount AS DECIMAL(12,2)) IS NULL THEN 'paid_amount: not a valid number' END,
        CASE WHEN c.last_updated_ts IS NOT NULL AND TRY_CAST(c.last_updated_ts AS TIMESTAMP) IS NULL THEN 'last_updated_ts: not a valid timestamp' END,
        CASE WHEN TRY_CAST(c.billed_amount AS DECIMAL(12,2)) < 0 THEN 'billed_amount: is negative' END,
        CASE WHEN TRY_CAST(c.paid_amount AS DECIMAL(12,2)) < 0 THEN 'paid_amount: is negative' END,
        CASE WHEN c.status IS NOT NULL AND c.status NOT IN ('PENDING','PAID','DENIED') THEN 'status: not an allowed value' END,
        CASE WHEN c.member_id IS NOT NULL AND m.member_id IS NULL THEN 'member_id: not found in members' END,
        CASE WHEN c.provider_id IS NOT NULL AND p.provider_id IS NULL THEN 'provider_id: not found in providers' END
      )) AS dq_reasons
    FROM claims_clean c
    LEFT JOIN workspace.hdp.silver_members m ON c.member_id = m.member_id
    LEFT JOIN workspace.hdp.silver_providers p ON c.provider_id = p.provider_id""")


# COMMAND ----------

# ================= run (members and providers before claims) =================
process_dataset("members", "member_id", check_members,
                {"date_of_birth": "DATE", "last_updated_ts": "TIMESTAMP"})
process_dataset("providers", "provider_id", check_providers,
                {"last_updated_ts": "TIMESTAMP"})
process_dataset("claims", "claim_id", check_claims,
                {"service_date": "DATE", "submitted_date": "DATE",
                 "billed_amount": "DECIMAL(12,2)", "paid_amount": "DECIMAL(12,2)",
                 "last_updated_ts": "TIMESTAMP"})

# COMMAND ----------

# MAGIC %md
# MAGIC
