# Databricks notebook source
from pyspark.sql import functions as F, Window

# ---------- reusable recipes ----------
def clean(df):
    """Trim every data column and turn '' into NULL (skip _metadata columns)."""
    for c in [c for c in df.columns if not c.startswith("_")]:
        df = df.withColumn(c, F.expr(f"NULLIF(TRIM({c}), '')"))
    return df

def split_valid(checked, casts, quarantine_table):
    """Bad rows -> quarantine table. Good rows -> converted to real types."""
    quarantine = checked.filter("size(dq_reasons) > 0")
    quarantine.write.mode("overwrite").saveAsTable(quarantine_table)
    valid = checked.filter("size(dq_reasons) = 0").drop("dq_reasons")
    for col, t in casts.items():
        valid = valid.withColumn(col, F.expr(f"TRY_CAST({col} AS {t})"))
    print(f"{quarantine_table}: {quarantine.count()} quarantined, {valid.count()} valid")
    return valid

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

def merge_into_silver(valid, target, key):
    if not spark.catalog.tableExists(target):
        valid.limit(0).write.saveAsTable(target)
        spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    batches = sorted(r._batch_id for r in valid.select("_batch_id").distinct().collect())
    for batch in batches:
        dedupe_latest(valid.filter(F.col("_batch_id") == batch), key).createOrReplaceTempView("updates")
        r = spark.sql(f"""
            MERGE INTO {target} t USING updates s ON t.{key} = s.{key}
            WHEN MATCHED AND s.last_updated_ts > t.last_updated_ts THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *""").first()
        print(f"{target} {batch}: {r.num_inserted_rows} inserted, {r.num_updated_rows} updated")


# COMMAND ----------

# ---------- members ----------
checked = clean(spark.table("workspace.hdp.bronze_members")).withColumn("dq_reasons", F.expr("""
  array_compact(array(
    CASE WHEN member_id IS NULL THEN 'member_id: is null' END,
    CASE WHEN last_updated_ts IS NULL THEN 'last_updated_ts: is null' END,
    CASE WHEN last_updated_ts IS NOT NULL AND TRY_CAST(last_updated_ts AS TIMESTAMP) IS NULL THEN 'last_updated_ts: not a valid timestamp' END,
    CASE WHEN date_of_birth IS NOT NULL AND TRY_CAST(date_of_birth AS DATE) IS NULL THEN 'date_of_birth: not a valid date' END,
    CASE WHEN gender IS NOT NULL AND gender NOT IN ('F','M','U') THEN 'gender: not an allowed value' END))"""))
valid = split_valid(checked, {"date_of_birth": "DATE", "last_updated_ts": "TIMESTAMP"},
                    "workspace.hdp.silver_members_quarantine")
merge_into_silver(valid, "workspace.hdp.silver_members", "member_id")

# COMMAND ----------

# ---------- providers ----------
checked = (clean(spark.table("workspace.hdp.bronze_providers"))
    .withColumn("_npi_ok", npi_is_valid("npi"))
    .withColumn("dq_reasons", F.expr("""
  array_compact(array(
    CASE WHEN provider_id IS NULL THEN 'provider_id: is null' END,
    CASE WHEN npi IS NULL THEN 'npi: is null' END,
    CASE WHEN last_updated_ts IS NULL THEN 'last_updated_ts: is null' END,
    CASE WHEN last_updated_ts IS NOT NULL AND TRY_CAST(last_updated_ts AS TIMESTAMP) IS NULL THEN 'last_updated_ts: not a valid timestamp' END,
    CASE WHEN npi IS NOT NULL AND NOT _npi_ok THEN 'npi: not a valid NPI' END))"""))
    .drop("_npi_ok"))
valid = split_valid(checked, {"last_updated_ts": "TIMESTAMP"}, "workspace.hdp.silver_providers_quarantine")
merge_into_silver(valid, "workspace.hdp.silver_providers", "provider_id")

# COMMAND ----------

# ---------- claims (after members + providers, because it checks against them) ----------
clean(spark.table("workspace.hdp.bronze_claims")).withColumn("status", F.upper("status")) \
    .createOrReplaceTempView("claims_clean")
checked = spark.sql("""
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
valid = split_valid(checked, {"service_date": "DATE", "submitted_date": "DATE",
                              "billed_amount": "DECIMAL(12,2)", "paid_amount": "DECIMAL(12,2)",
                              "last_updated_ts": "TIMESTAMP"},
                    "workspace.hdp.silver_claims_quarantine")
merge_into_silver(valid, "workspace.hdp.silver_claims", "claim_id")

# COMMAND ----------

# MAGIC %md
# MAGIC