"""Prove Spark + Delta work together before writing any pipeline code.

Run from the repo root:  python -m scripts.smoke_test
"""
import shutil
from pathlib import Path

from delta.tables import DeltaTable

from src.common.config import load_config
from src.common.spark import get_spark

cfg = load_config()
spark = get_spark(cfg)
print(f"Spark version: {spark.version}")

path = str(Path(cfg["paths"]["control"]) / "_smoke_test")
shutil.rmtree(path, ignore_errors=True)  # start clean so reruns give the same output

# Version 0: initial write
spark.createDataFrame(
    [("C1", "PENDING", 100.0), ("C2", "PAID", 250.0)],
    "claim_id string, status string, amount double",
).write.format("delta").save(path)

# Version 1: MERGE an update (C1 becomes PAID) and a new claim (C3).
# This is the operation we'll rely on for idempotent, late-arriving updates.
updates = spark.createDataFrame(
    [("C1", "PAID", 100.0), ("C3", "DENIED", 75.0)],
    "claim_id string, status string, amount double",
)
(
    DeltaTable.forPath(spark, path).alias("t")
    .merge(updates.alias("s"), "t.claim_id = s.claim_id")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

print("Current table:")
spark.read.format("delta").load(path).orderBy("claim_id").show()

print("Time travel to version 0 (before the MERGE):")
spark.read.format("delta").option("versionAsOf", 0).load(path).orderBy("claim_id").show()

print("Table history:")
DeltaTable.forPath(spark, path).history().select("version", "operation").orderBy("version").show()

shutil.rmtree(path, ignore_errors=True)
spark.stop()
print("SMOKE TEST PASSED")
