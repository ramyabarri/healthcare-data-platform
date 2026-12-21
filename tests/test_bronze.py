import json
from pathlib import Path

import pytest

from src.bronze.ingest import ingest
from src.common.audit import new_run_id
from src.common.config import load_datasets, table_path

DATASETS = load_datasets()
MEMBER_HEADER = "member_id,first_name,last_name,date_of_birth,gender,city,state,zip_code,last_updated_ts"


def write_members(cfg, batch_id, lines, header=MEMBER_HEADER):
    folder = Path(cfg["paths"]["landing"]) / "members" / batch_id
    folder.mkdir(parents=True)
    (folder / "members.csv").write_text("\n".join([header, *lines]) + "\n")


def write_claims(cfg, batch_id, rows):
    folder = Path(cfg["paths"]["landing"]) / "claims" / batch_id
    folder.mkdir(parents=True)
    (folder / "claims.json").write_text("".join(json.dumps(r) + "\n" for r in rows))


def bronze(spark, cfg, dataset):
    return spark.read.format("delta").load(table_path(cfg, "bronze", dataset))


def run_log(spark, cfg):
    return spark.read.format("delta").load(table_path(cfg, "control", "run_log")).collect()


def test_csv_lands_as_strings_with_metadata(spark, cfg):
    write_members(cfg, "batch_001", ["M1,Ann,Lee,1980-01-31,F,Cork,MA,02139,2026-01-01 10:00:00"])
    ingest(spark, cfg, DATASETS, "members", "batch_001", new_run_id())

    df = bronze(spark, cfg, "members")
    assert all(t == "string" for c, t in df.dtypes if c != "_ingest_ts")
    [row] = df.collect()
    assert row.zip_code == "02139"  # leading zero kept
    assert row._batch_id == "batch_001"
    assert row._source_file.endswith("members/batch_001/members.csv")
    assert row._ingest_ts is not None


def test_bad_values_are_kept_exactly_as_received(spark, cfg):
    write_claims(cfg, "batch_001", [
        {"claim_id": "C1", "billed_amount": "-315.97", "status": " PAYED"},
        {"claim_id": None, "billed_amount": "abc", "status": "Paid "},
    ])
    ingest(spark, cfg, DATASETS, "claims", "batch_001", new_run_id())

    rows = {r.billed_amount: r for r in bronze(spark, cfg, "claims").collect()}
    assert set(rows) == {"-315.97", "abc"}  # nothing cast, nothing dropped
    assert rows["abc"].claim_id is None
    assert rows["-315.97"].status == " PAYED"  # whitespace untouched
    assert rows["abc"].member_id is None  # field missing from the JSON -> NULL


def test_rerunning_a_batch_adds_nothing(spark, cfg):
    write_members(cfg, "batch_001", ["M1,Ann,Lee,1980-01-31,F,Cork,MA,02139,2026-01-01 10:00:00",
                                     "M2,Bo,Kim,1990-05-05,M,Galway,NY,10001,2026-01-01 10:00:00"])
    ingest(spark, cfg, DATASETS, "members", "batch_001", new_run_id())
    ingest(spark, cfg, DATASETS, "members", "batch_001", new_run_id())

    assert bronze(spark, cfg, "members").count() == 2
    assert sorted(r.status for r in run_log(spark, cfg)) == ["SKIPPED", "SUCCESS"]


def test_new_batch_is_appended(spark, cfg):
    write_members(cfg, "batch_001", ["M1,Ann,Lee,1980-01-31,F,Cork,MA,02139,2026-01-01 10:00:00"])
    write_members(cfg, "batch_002", ["M1,Ann,Lee,1980-01-31,F,Dublin,MA,02139,2026-07-01 10:00:00"])
    ingest(spark, cfg, DATASETS, "members", "batch_001", new_run_id())
    ingest(spark, cfg, DATASETS, "members", "batch_002", new_run_id())

    # Both versions of M1 are kept: Bronze is history, Silver picks the latest.
    assert sorted(r.city for r in bronze(spark, cfg, "members").collect()) == ["Cork", "Dublin"]


def test_csv_with_unexpected_header_fails_and_is_logged(spark, cfg):
    # Columns swapped. Without enforceSchema=false, Spark would silently load
    # first_name into member_id by position.
    swapped = "first_name,member_id,last_name,date_of_birth,gender,city,state,zip_code,last_updated_ts"
    write_members(cfg, "batch_001", ["Ann,M1,Lee,1980-01-31,F,Cork,MA,02139,2026-01-01 10:00:00"],
                  header=swapped)
    with pytest.raises(Exception):
        ingest(spark, cfg, DATASETS, "members", "batch_001", new_run_id())

    [log] = run_log(spark, cfg)
    assert log.status == "FAILED"
