"""Check Silver claims, members and providers against the batch manifests.

Run from the repo root, after pipelines.run_silver has processed batches 1 and 2
(and optionally batch 3: its checks are added when batch_003 is in Bronze):
    python -m scripts.check_silver
"""
import json
from pathlib import Path

from pyspark.sql import functions as F

from src.common.config import load_config, table_path
from src.common.spark import get_spark

cfg = load_config()
spark = get_spark(cfg)
manifest = lambda b: json.loads((Path(cfg["paths"]["landing"]) / "_manifests" / f"batch_00{b}.json").read_text())
m1, m2 = manifest(1), manifest(2)

silver = spark.read.format("delta").load(table_path(cfg, "silver", "claims"))
bronze = spark.read.format("delta").load(table_path(cfg, "bronze", "claims"))
has_b3 = bronze.filter(F.col("_batch_id") == "batch_003").limit(1).count() == 1
m3 = manifest(3) if has_b3 else None


def bronze_ids(batches):
    return bronze.filter(F.col("_batch_id").isin(batches)).select("claim_id").distinct()


batch1_ids = bronze_ids(["batch_001"])

# Claims that existed after batch 1 and were changed by batch 2
updated = silver.filter(F.col("_batch_id") == "batch_002").join(batch1_ids, "claim_id", "left_semi")
updated_by_status = {r.status: r["count"] for r in updated.groupBy("status").count().collect()}
# "New in batch 2" = first seen in batch 2's Bronze. (Not Silver's _batch_id: batch 3
# can settle a batch-2 claim, which moves its _batch_id to batch_003.)
new_from_b2 = (silver.join(bronze_ids(["batch_002"]), "claim_id", "left_semi")
               .join(batch1_ids, "claim_id", "left_anti"))

stale_ids = m2["claims"]["stale_resends"]["claim_ids"]
stale = silver.filter(F.col("claim_id").isin(stale_ids))

expected_rows = m1["row_counts"]["claims"] + m2["claims"]["new_claims"] + (m3["claims"]["new_claims"] if has_b3 else 0)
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

if has_b3:
    upd3 = m3["claims"]["status_updates_from_earlier_batches"]
    stale3_ids = m3["claims"]["stale_resends"]["claim_ids"]
    for outcome in ("PAID", "DENIED"):
        ids = upd3[f"PENDING->{outcome}"]["claim_ids"]
        checks.append((f"batch-3 settlements now {outcome}", len(ids),
                       silver.filter(F.col("claim_id").isin(ids) & (F.col("status") == outcome)
                                     & (F.col("_batch_id") == "batch_003")).count()))
    new_from_b3 = (silver.join(bronze_ids(["batch_003"]), "claim_id", "left_semi")
                   .join(bronze_ids(["batch_001", "batch_002"]), "claim_id", "left_anti"))
    checks += [
        ("new claims from batch 3", m3["claims"]["new_claims"], new_from_b3.count()),
        ("batch-3 stale resends still settled", len(stale3_ids),
         silver.filter(F.col("claim_id").isin(stale3_ids) & (F.col("status") != "PENDING")
                       & (F.col("_batch_id") != "batch_003")).count()),
    ]

# Members and providers: each later batch holds changed rows (updates) and new ones (inserts).
members = spark.read.format("delta").load(table_path(cfg, "silver", "members"))
providers = spark.read.format("delta").load(table_path(cfg, "silver", "providers"))
b3_new_members = m3["members"]["new"] if has_b3 else 0
b3_new_providers = m3["providers"]["new_valid"] if has_b3 else 0
# Members batch 3 moved again now carry _batch_id batch_003, not batch_002
moved_again = m3["members"]["changed_address_again"]["count"] if has_b3 else 0
bad_npi_ids = m2["providers"]["invalid_npi"]["provider_ids"]
provider_q = (spark.read.format("delta").load(table_path(cfg, "silver", "providers_quarantine"))
              .select("provider_id").collect())
checks += [
    ("members in Silver", m1["row_counts"]["members"] + m2["members"]["new"] + b3_new_members,
     members.count()),
    ("members updated by batch 2 (moved address)", m2["members"]["changed_address"] - moved_again,
     members.filter(F.col("_batch_id") == "batch_002").count() - m2["members"]["new"]),
    ("providers in Silver", m1["row_counts"]["providers"] + m2["providers"]["new_valid"] + b3_new_providers,
     providers.count()),
    ("providers quarantined for invalid NPI", len(bad_npi_ids),
     sum(r.provider_id in bad_npi_ids for r in provider_q)),
    ("invalid-NPI providers kept out of Silver", 0,
     providers.filter(F.col("provider_id").isin(bad_npi_ids)).count()),
]

if has_b3:
    bronze_members = spark.read.format("delta").load(table_path(cfg, "bronze", "members"))
    again_ids = m3["members"]["changed_address_again"]["member_ids"]
    checks += [
        ("members updated by batch 3 (moved address)", m3["members"]["changed_address"],
         members.filter(F.col("_batch_id") == "batch_003").count() - b3_new_members),
        # 3 versions in Bronze = what Gold's SCD2 will turn into 3 dim_member rows
        ("members with 3 versions in Bronze", len(again_ids),
         bronze_members.filter(F.col("member_id").isin(again_ids)).groupBy("member_id").count()
         .filter("count = 3").count()),
        ("providers updated by batch 3 (specialty)", m3["providers"]["changed_specialty"]["count"],
         providers.filter(F.col("_batch_id") == "batch_003").count() - b3_new_providers),
    ]

print(f"\n{'check':45} {'expected':>9} {'actual':>8}")
for name, expected, actual in checks:
    print(f"{name:45} {expected:>9} {actual:>8}  {'OK' if expected == actual else 'MISMATCH'}")
ok = all(e == a for _, e, a in checks)
print("\nSILVER CHECK PASSED" if ok else "\nSILVER CHECK FAILED")
