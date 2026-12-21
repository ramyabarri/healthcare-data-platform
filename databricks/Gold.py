# Databricks notebook source
from pyspark.sql import functions as F

# ---------- dim_date ----------
spark.sql("""
CREATE OR REPLACE TABLE workspace.hdp.dim_date AS
WITH days AS (SELECT explode(sequence(DATE'2024-01-01', DATE'2027-12-31')) AS full_date)
SELECT CAST(date_format(full_date, 'yyyyMMdd') AS INT) AS date_key, full_date,
  year(full_date) AS year, quarter(full_date) AS quarter, month(full_date) AS month,
  date_format(full_date, 'MMMM') AS month_name, date_format(full_date, 'yyyy-MM') AS year_month,
  day(full_date) AS day_of_month, (dayofweek(full_date) + 5) % 7 + 1 AS day_of_week,
  date_format(full_date, 'EEEE') AS day_name, dayofweek(full_date) IN (1, 7) AS is_weekend,
  weekofyear(full_date) AS iso_week,
  year(date_add(full_date, 4 - ((dayofweek(full_date) + 5) % 7 + 1))) AS iso_year
FROM days
UNION ALL
SELECT -1, NULL, NULL, NULL, NULL, 'Unknown', 'Unknown', NULL, NULL, 'Unknown', NULL, NULL, NULL
""")

# COMMAND ----------

# ---------- SCD2 dimensions ----------
def build_scd2(silver_table, dim_table, key, columns, sk_name):
    start = (spark.sql(f"DESCRIBE HISTORY {silver_table}")
             .filter("operation = 'SET TBLPROPERTIES'").agg(F.min("version")).first()[0])
    cols = ", ".join(columns)
    spark.sql(f"""
    CREATE OR REPLACE TABLE {dim_table} AS
    WITH changes AS (
      SELECT {key}, {cols}, last_updated_ts
      FROM table_changes('{silver_table}', {start})
      WHERE _change_type IN ('insert', 'update_postimage')),
    versions AS (
      SELECT *,
        ROW_NUMBER() OVER (PARTITION BY {key} ORDER BY last_updated_ts) AS version_no,
        LEAD(last_updated_ts) OVER (PARTITION BY {key} ORDER BY last_updated_ts) AS next_ts
      FROM changes)
    SELECT xxhash64({key}, last_updated_ts) AS {sk_name}, {key}, {cols},
      CASE WHEN version_no = 1 THEN TIMESTAMP'1900-01-01 00:00:00' ELSE last_updated_ts END AS valid_from,
      COALESCE(next_ts, TIMESTAMP'9999-12-31 00:00:00') AS valid_to,
      next_ts IS NULL AS is_current
    FROM versions""")
    print(f"{dim_table}: {spark.table(dim_table).count()} rows")

build_scd2("workspace.hdp.silver_members", "workspace.hdp.dim_member", "member_id",
           ["first_name", "last_name", "date_of_birth", "gender", "city", "state", "zip_code"], "member_sk")
build_scd2("workspace.hdp.silver_providers", "workspace.hdp.dim_provider", "provider_id",
           ["npi", "provider_name", "specialty", "city", "state"], "provider_sk")


# COMMAND ----------

# ---------- fact_claims ----------
spark.sql("""
CREATE OR REPLACE TABLE workspace.hdp.fact_claims AS
SELECT c.claim_id, m.member_sk, p.provider_sk,
  COALESCE(CAST(date_format(c.service_date, 'yyyyMMdd') AS INT), -1)   AS service_date_key,
  COALESCE(CAST(date_format(c.submitted_date, 'yyyyMMdd') AS INT), -1) AS submitted_date_key,
  c.policy_id, c.diagnosis_code, c.procedure_code, c.status, c.denial_reason,
  c.billed_amount, c.paid_amount, c.last_updated_ts
FROM workspace.hdp.silver_claims c
LEFT JOIN workspace.hdp.dim_member m
  ON c.member_id = m.member_id AND c.service_date >= m.valid_from AND c.service_date < m.valid_to
LEFT JOIN workspace.hdp.dim_provider p
  ON c.provider_id = p.provider_id AND c.service_date >= p.valid_from AND c.service_date < p.valid_to
""")

# COMMAND ----------

# ---------- reconciliation: stop the job if Gold doesn't match Silver ----------
r = spark.sql("""
SELECT (SELECT COUNT(*) FROM workspace.hdp.silver_claims) AS silver_rows,
       (SELECT COUNT(*) FROM workspace.hdp.fact_claims)   AS fact_rows,
       (SELECT SUM(billed_amount) FROM workspace.hdp.silver_claims) AS silver_billed,
       (SELECT SUM(billed_amount) FROM workspace.hdp.fact_claims)   AS fact_billed,
       (SELECT COUNT(*) FROM workspace.hdp.fact_claims
        WHERE member_sk IS NULL OR provider_sk IS NULL)            AS missing_keys""").first()
print(r)
assert r.silver_rows == r.fact_rows, "Row count mismatch between Silver and Gold"
assert r.silver_billed == r.fact_billed, "Billed amount mismatch between Silver and Gold"
assert r.missing_keys == 0, "Some claims have no matching member or provider version"
print("Gold reconciliation passed ✅")