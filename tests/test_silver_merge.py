import json
import shutil
from pathlib import Path

from pyspark.sql import functions as F

from src.bronze.ingest import ingest
from src.common.audit import new_run_id
from src.common.config import load_datasets, table_path
from src.common.watermark import get_watermark
from src.silver.process import dedupe_latest, run_incremental

DATASETS = load_datasets()


def claim(claim_id, status, ts, **extra):
    return {"claim_id": claim_id, "member_id": "M1", "provider_id": "P1", "policy_id": "POL1",
            "service_date": "2026-06-01", "submitted_date": "2026-06-02", "diagnosis_code": "I10",
            "procedure_code": "99213", "billed_amount": "100.00",
            "paid_amount": "80.00" if status == "PAID" else None, "status": status,
            "denial_reason": None, "last_updated_ts": ts, **extra}


def land_batch(spark, cfg, batch_id, claims):
    """Write landing files for one batch and load them to Bronze, like run_bronze does."""
    landing = Path(cfg["paths"]["landing"])
    files = {
        "members": "member_id,first_name,last_name,date_of_birth,gender,city,state,zip_code,last_updated_ts\n"
                   "M1,Ann,Lee,1980-01-31,F,Cork,MA,02139,2026-01-01 10:00:00\n",
        "providers": "provider_id,npi,provider_name,specialty,city,state,last_updated_ts\n"
                     "P1,1234567893,Dr A,Radiology,Cork,MA,2026-01-01 10:00:00\n",
    }
    for name, text in files.items():
        (landing / name / batch_id).mkdir(parents=True)
        (landing / name / batch_id / f"{name}.csv").write_text(text)
    (landing / "claims" / batch_id).mkdir(parents=True)
    (landing / "claims" / batch_id / "claims.json").write_text("".join(json.dumps(c) + "\n" for c in claims))
    for name in ("members", "providers", "claims"):
        ingest(spark, cfg, DATASETS, name, batch_id, new_run_id())


def silver(spark, cfg):
    return {r.claim_id: r for r in spark.read.format("delta").load(table_path(cfg, "silver", "claims")).collect()}


def test_dedupe_keeps_newest_version(spark):
    df = spark.createDataFrame([("C1", "PENDING", 1), ("C1", "PAID", 2), ("C2", "PAID", 5), ("C2", "PAID", 5)],
                               "claim_id string, status string, v int")
    assert sorted(map(tuple, dedupe_latest(df, ["claim_id"], "v").collect())) == [("C1", "PAID", 2), ("C2", "PAID", 5)]


def test_pending_claim_becomes_paid_without_duplicates(spark, cfg):
    land_batch(spark, cfg, "batch_001", [claim("C1", "PENDING", "2026-06-02 10:00:00")])
    run_incremental(spark, cfg, DATASETS, "claims", new_run_id())
    assert silver(spark, cfg)["C1"].status == "PENDING"

    land_batch(spark, cfg, "batch_002", [claim("C1", "PAID", "2026-07-03 10:00:00")])
    run_incremental(spark, cfg, DATASETS, "claims", new_run_id())
    rows = silver(spark, cfg)
    assert len(rows) == 1
    assert (rows["C1"].status, rows["C1"]._batch_id) == ("PAID", "batch_002")


def test_stale_resend_does_not_overwrite_newer_status(spark, cfg):
    land_batch(spark, cfg, "batch_001", [claim("C1", "PAID", "2026-06-20 10:00:00")])
    land_batch(spark, cfg, "batch_002", [claim("C1", "PENDING", "2026-06-02 10:00:00")])  # older version
    run_incremental(spark, cfg, DATASETS, "claims", new_run_id())
    assert silver(spark, cfg)["C1"].status == "PAID"


def test_two_versions_in_one_file_keeps_latest(spark, cfg):
    land_batch(spark, cfg, "batch_001", [claim("C1", "PENDING", "2026-06-02 10:00:00"),
                                         claim("C1", "DENIED", "2026-06-09 10:00:00"),
                                         claim("C1", "DENIED", "2026-06-09 10:00:00")])  # exact dup
    run_incremental(spark, cfg, DATASETS, "claims", new_run_id())
    rows = silver(spark, cfg)
    assert len(rows) == 1 and rows["C1"].status == "DENIED"


def test_batches_processed_in_order_and_watermark_moves(spark, cfg):
    land_batch(spark, cfg, "batch_001", [claim("C1", "PENDING", "2026-06-02 10:00:00")])
    land_batch(spark, cfg, "batch_002", [claim("C1", "PAID", "2026-07-03 10:00:00"),
                                         claim("C2", "PENDING", "2026-07-04 10:00:00")])
    # Both batches are new: one run picks up both, oldest first.
    assert run_incremental(spark, cfg, DATASETS, "claims", new_run_id()) == ["batch_001", "batch_002"]

    last_load = (spark.read.format("delta").load(table_path(cfg, "bronze", "claims"))
                 .agg(F.max(F.unix_micros("_ingest_ts"))).first()[0])
    assert get_watermark(spark, cfg, "claims", "silver") == last_load
    assert run_incremental(spark, cfg, DATASETS, "claims", new_run_id()) == []  # nothing new


def test_reprocessing_everything_gives_the_same_result(spark, cfg):
    land_batch(spark, cfg, "batch_001", [claim("C1", "PENDING", "2026-06-02 10:00:00"),
                                         claim("C2", "PAID", "2026-06-05 10:00:00"),
                                         claim("C3", "PAYED", "2026-06-05 10:00:00")])  # quarantined
    land_batch(spark, cfg, "batch_002", [claim("C1", "PAID", "2026-07-03 10:00:00")])
    run_incremental(spark, cfg, DATASETS, "claims", new_run_id())
    first = silver(spark, cfg)
    quarantine_path = table_path(cfg, "silver", "claims_quarantine")

    # Simulate a crash before the watermark was saved: delete it and run again.
    shutil.rmtree(table_path(cfg, "control", "watermarks"))
    run_incremental(spark, cfg, DATASETS, "claims", new_run_id())

    assert silver(spark, cfg) == first  # same rows, same values, same _batch_id
    assert spark.read.format("delta").load(quarantine_path).count() == 1
