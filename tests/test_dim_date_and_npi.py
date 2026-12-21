from datetime import date

from delta.tables import DeltaTable

from data_generator.generate import npi_with_check_digit
from src.common.config import load_datasets, table_path
from src.gold.dim_date import UNKNOWN_DATE_KEY, build_dim_date
from src.silver.dq import npi_is_valid, validate
from src.silver.process import merge_into_silver

PROVIDERS = load_datasets()["providers"]


def check_npis(spark, values):
    df = spark.createDataFrame([(v,) for v in values], "npi string")
    return [r.ok for r in df.select(npi_is_valid("npi").alias("ok")).collect()]


def test_valid_npis_pass(spark):
    # 1234567893 is the example NPI in the CMS documentation; the others come
    # from the generator's own check-digit function.
    valid = ["1234567893", npi_with_check_digit("123456789"), npi_with_check_digit("298765432")]
    assert check_npis(spark, valid) == [True, True, True]


def test_invalid_npis_fail(spark):
    wrong_check_digit = "1234567894"
    assert check_npis(spark, [wrong_check_digit, "123456789", "12345678930", "12345abc93"]) == [False] * 4


def test_invalid_npi_is_quarantined(spark):
    cols = list(PROVIDERS["schema"])
    rows = [["P1", "1234567893", "Dr A", "Radiology", "Cork", "MA", "2026-01-01 10:00:00"],
            ["P2", "1234567894", "Dr B", "Radiology", "Cork", "MA", "2026-01-01 10:00:00"]]
    df = (spark.createDataFrame(rows, ", ".join(f"{c} string" for c in cols))
          .selectExpr("*", "current_timestamp() AS _ingest_ts", "'t' AS _source_file", "'batch_001' AS _batch_id"))
    valid, quarantine = validate(df, PROVIDERS, {})
    assert [r.provider_id for r in valid.collect()] == ["P1"]
    assert [(r.provider_id, r.dq_reasons) for r in quarantine.collect()] == [("P2", ["npi: not a valid NPI"])]


def test_dim_date(spark):
    dim = build_dim_date(spark, "2026-01-01", "2026-12-31")
    rows = {r.date_key: r for r in dim.collect()}
    assert len(rows) == 365 + 1  # every day of 2026 + the Unknown row
    sat = rows[20261219]
    assert sat.full_date == date(2026, 12, 19)
    assert (sat.year, sat.quarter, sat.month, sat.month_name) == (2026, 4, 12, "December")
    assert (sat.day_name, sat.day_of_week, sat.is_weekend) == ("Saturday", 6, True)
    assert (rows[20261214].day_name, rows[20261214].day_of_week, rows[20261214].is_weekend) == ("Monday", 1, False)
    assert rows[UNKNOWN_DATE_KEY].month_name == "Unknown"


def test_silver_tables_have_change_data_feed(spark, cfg):
    df = spark.createDataFrame([("P1", "2026-01-01 10:00:00")], "provider_id string, last_updated_ts string")
    ds = {"primary_key": ["provider_id"], "version_column": "last_updated_ts"}
    merge_into_silver(spark, cfg, "providers", ds, df)
    props = DeltaTable.forPath(spark, table_path(cfg, "silver", "providers")).detail().first().properties
    assert props.get("delta.enableChangeDataFeed") == "true"
