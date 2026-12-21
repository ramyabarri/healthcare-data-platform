"""Compare the claims quarantine table with what the generator planted (the manifest).

Run from the repo root, after pipelines.run_silver for the batch:
    python -m scripts.check_quarantine --batch batch_002
"""
import argparse
import json
from pathlib import Path

from pyspark.sql import functions as F

from src.common.config import load_config, table_path
from src.common.spark import get_spark

# Manifest defect name -> the reason our DQ rules should give for it
EXPECTED_REASON = {
    "null_claim_id": "claim_id: is null",
    "null_member_id": "member_id: is null",
    "null_provider_id": "provider_id: is null",
    "orphan_member_id": "member_id: not found in members",
    "negative_billed_amount": "billed_amount: is negative",
    "invalid_status": "status: not an allowed value",
}

parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
parser.add_argument("--batch", required=True)
args = parser.parse_args()

cfg = load_config()
spark = get_spark(cfg)
manifest = json.loads((Path(cfg["paths"]["landing"]) / "_manifests" / f"{args.batch}.json").read_text())
planted = manifest["claims"].get("defects", {})  # batch_001 is clean: no defects key

quarantine = (spark.read.format("delta").load(table_path(cfg, "silver", "claims_quarantine"))
              .filter(F.col("_batch_id") == args.batch))
# explode = one row per reason (like Snowflake's LATERAL FLATTEN), then count per reason
actual = {r.reason: r["count"] for r in
          quarantine.select(F.explode("dq_reasons").alias("reason")).groupBy("reason").count().collect()}

all_ok = True
print(f"\n{'reason':40} {'planted':>8} {'quarantined':>12}")
for defect, reason in EXPECTED_REASON.items():
    expected, got = planted.get(defect, {}).get("count", 0), actual.pop(reason, 0)
    all_ok &= expected == got
    print(f"{reason:40} {expected:>8} {got:>12}  {'OK' if expected == got else 'MISMATCH'}")
for reason, got in actual.items():  # anything we quarantined that wasn't planted
    all_ok = False
    print(f"{reason:40} {0:>8} {got:>12}  UNEXPECTED")

total = quarantine.count()
expected_total = sum(d["count"] for d in planted.values())
all_ok &= total == expected_total
print(f"{'rows in quarantine':40} {expected_total:>8} {total:>12}")
print("\nQUARANTINE CHECK PASSED" if all_ok else "\nQUARANTINE CHECK FAILED")
