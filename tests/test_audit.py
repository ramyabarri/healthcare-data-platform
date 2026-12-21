import pytest

from src.common.audit import audit_step, new_run_id
from src.common.config import table_path


def read_log(spark, cfg):
    return spark.read.format("delta").load(table_path(cfg, "control", "run_log")).collect()


def test_successful_step_is_logged_with_counts(spark, cfg):
    run_id = new_run_id()
    with audit_step(spark, cfg, run_id, "batch_001", "claims", "bronze") as step:
        step["rows_in"] = 10
        step["rows_out"] = 10

    [row] = read_log(spark, cfg)
    assert (row.run_id, row.status, row.rows_in, row.rows_out) == (run_id, "SUCCESS", 10, 10)
    assert row.rows_quarantined is None  # not set by this step, stays NULL
    assert row.error is None
    assert row.end_ts >= row.start_ts


def test_failed_step_is_logged_and_error_still_raised(spark, cfg):
    with pytest.raises(ZeroDivisionError):
        with audit_step(spark, cfg, new_run_id(), "batch_001", "claims", "silver"):
            1 / 0

    [row] = read_log(spark, cfg)
    assert row.status == "FAILED"
    assert row.error.startswith("ZeroDivisionError")


def test_steps_append(spark, cfg):
    run_id = new_run_id()
    for layer in ("bronze", "silver"):
        with audit_step(spark, cfg, run_id, "batch_001", "claims", layer):
            pass
    assert sorted(r.layer for r in read_log(spark, cfg)) == ["bronze", "silver"]
