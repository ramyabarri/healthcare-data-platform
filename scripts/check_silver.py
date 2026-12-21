"""Check Silver claims, members and providers against the batch manifests.

Run from the repo root, after pipelines.run_silver has processed both batches:
    python -m scripts.check_silver
"""
import json
from pathlib import Path

from pyspark.sql import functions as F

from src.common.config import load_config, table_path
from src.common.spark import get_spark

cfg = load_config()
spark = get_spark(cfg)
m1, m2 = (json.loads((Path(cfg["paths"]["landing"]) / "_manifests" / f"batch_00{b}.json").read_text())
          for b in (1, 2))

silver = spark.read.format("delta").load(table_path(cfg, "silver", "claims"))
batch1_ids = (spark.read.format("delta").load(table_path(cfg, "bronze", "claims"))
              .filter(F.col("_batch_id") == "batch_001").select("claim_id").distinct())

# Claims that existed after batch 1 and were changed by batch 2
updated = silver.filter(F.col("_batch_id") == "batch_002").join(batch1_ids, "claim_id", "left_semi")
updated_by_status = {r.status: r["count"] for r in updated.groupBy("status").count().collect()}
new_from_b2 = silver.filter(F.col("_batch_id") == "batch_002").join(batch1_ids, "claim_id", "left_anti")

stale_ids = m2["claims"]["stale_resends"]["claim_ids"]
stale = silver.filter(F.col("claim_id").isin(stale_ids))

expected_rows = m1["row_counts"]["claims"] + m2["claims"]["new_claims"]
upd = m2["claims"]["status_updates_from_batch_1"]
checks = [
    ("total claims in Silver", expected_rows, silver.count()),
    ("duplicate claim_ids", 0, silver.groupBy("claim_id").count().filter("count > 1").count()),
    ("batch-1 claims now PAID (were PENDING)", upd["PENDING->PAID"], updated_by_status.get("PAID", 0)),
    ("batch-1 claims now DENIED (were PENDING)", upd["PENDING->DENIED"], updated_by_status.get("DENIED", 0)),
    ("batch-1 claims moved back to PENDING", 0, updated_by_status.get("PENDING", 0)),
    ("new claims from batch 2", m2["claims"]["new_claims"], new_from_b2.count()),
    ("stale resends still settled (not PENDING)", len(stale_ids),
     stale.filter((F.col("status") != "PENDING") & (F.col("_batch_id") == "batch_001")).count()),
]

# Members and providers: batch 2 holds changed rows (updates) and new ones (inserts).
members = spark.read.format("delta").load(table_path(cfg, "silver", "members"))
providers = spark.read.format("delta").load(table_path(cfg, "silver", "providers"))
bad_npi_ids = m2["providers"]["invalid_npi"]["provider_ids"]
provider_q = (spark.read.format("delta").load(table_path(cfg, "silver", "providers_quarantine"))
              .select("provider_id").collect())
checks += [
    ("members in Silver", m1["row_counts"]["members"] + m2["members"]["new"], members.count()),
    ("members updated by batch 2 (moved address)", m2["members"]["changed_address"],
     members.filter(F.col("_batch_id") == "batch_002").count() - m2["members"]["new"]),
    ("providers in Silver", m1["row_counts"]["providers"] + m2["providers"]["new_valid"], providers.count()),
    ("providers quarantined for invalid NPI", len(bad_npi_ids),
     sum(r.provider_id in bad_npi_ids for r in provider_q)),
    ("invalid-NPI providers kept out of Silver", 0,
     providers.filter(F.col("provider_id").isin(bad_npi_ids)).count()),
]

print(f"\n{'check':45} {'expected':>9} {'actual':>8}")
for name, expected, actual in checks:
    print(f"{name:45} {expected:>9} {actual:>8}  {'OK' if expected == actual else 'MISMATCH'}")
ok = all(e == a for _, e, a in checks)
print("\nSILVER CHECK PASSED" if ok else "\nSILVER CHECK FAILED")
