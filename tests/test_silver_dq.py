from decimal import Decimal

from pyspark.sql import functions as F

from src.common.config import load_datasets, table_path
from src.silver.clean import clean_strings
from src.silver.dq import validate, write_quarantine

CLAIMS = load_datasets()["claims"]
GOOD_CLAIM = {
    "claim_id": "C1", "member_id": "M1", "provider_id": "P1", "policy_id": "POL1",
    "service_date": "2026-07-01", "submitted_date": "2026-07-02", "diagnosis_code": "I10",
    "procedure_code": "99213", "billed_amount": "100.00", "paid_amount": None,
    "status": "PENDING", "denial_reason": None, "last_updated_ts": "2026-07-02 10:00:00",
}


def bronze_claims(spark, *changes, batch_id="batch_001"):
    """Bronze-shaped claims: each argument is a dict of changes to GOOD_CLAIM."""
    rows = [{**GOOD_CLAIM, "claim_id": f"C{i}", **c} for i, c in enumerate(changes, start=1)]
    cols = list(CLAIMS["schema"])
    df = spark.createDataFrame([[r[c] for c in cols] for r in rows], ", ".join(f"{c} string" for c in cols))
    return (df.withColumn("_ingest_ts", F.current_timestamp())
              .withColumn("_source_file", F.lit("test.json"))
              .withColumn("_batch_id", F.lit(batch_id)))


def refs(spark, members=("M1",), providers=("P1",)):
    return {"members": spark.createDataFrame([(m,) for m in members], "key string"),
            "providers": spark.createDataFrame([(p,) for p in providers], "key string")}


def reasons_by_claim(quarantine):
    return {r.claim_id: sorted(r.dq_reasons) for r in quarantine.collect()}


def test_clean_strings_trims_blanks_and_uppercases_only_configured_columns(spark):
    df = bronze_claims(spark, {"status": " paid ", "diagnosis_code": "  ", "member_id": " m1 "})
    [row] = clean_strings(df, CLAIMS).collect()
    assert row.status == "PAID"             # in clean.uppercase
    assert row.diagnosis_code is None       # blank -> NULL
    assert row.member_id == "m1"            # trimmed, but NOT upper-cased


def test_good_row_is_valid_and_typed(spark):
    valid, quarantine = validate(bronze_claims(spark, {}), CLAIMS, refs(spark))
    assert quarantine.count() == 0
    [row] = valid.collect()
    assert row.billed_amount == Decimal("100.00")
    assert dict(valid.dtypes)["service_date"] == "date"
    assert row._batch_id == "batch_001"


def test_fixable_status_passes(spark):
    valid, quarantine = validate(bronze_claims(spark, {"status": " paid"}, {"status": "Pending "}),
                                 CLAIMS, refs(spark))
    assert quarantine.count() == 0
    assert sorted(r.status for r in valid.collect()) == ["PAID", "PENDING"]


def test_each_rule_quarantines_with_its_reason(spark):
    df = bronze_claims(spark,
                       {"member_id": None},              # C1
                       {"billed_amount": "-5.00"},       # C2
                       {"status": "PAYED"},              # C3
                       {"member_id": "M999"},            # C4: not in members
                       {"billed_amount": "abc"},         # C5: can't be cast
                       {"service_date": "2026-13-45"},   # C6: not a real date
                       {})                               # C7: fine
    valid, quarantine = validate(df, CLAIMS, refs(spark))
    assert reasons_by_claim(quarantine) == {
        "C1": ["member_id: is null"],                    # NOT also "not found in members"
        "C2": ["billed_amount: is negative"],
        "C3": ["status: not an allowed value"],
        "C4": ["member_id: not found in members"],
        "C5": ["billed_amount: not a valid decimal(12,2)"],
        "C6": ["service_date: not a valid date"],
    }
    assert [r.claim_id for r in valid.collect()] == ["C7"]


def test_row_with_two_problems_gets_both_reasons(spark):
    _, quarantine = validate(bronze_claims(spark, {"provider_id": "P999", "paid_amount": "-1"}),
                             CLAIMS, refs(spark))
    assert reasons_by_claim(quarantine)["C1"] == ["paid_amount: is negative",
                                                  "provider_id: not found in providers"]


def test_quarantine_keeps_original_values(spark):
    _, quarantine = validate(bronze_claims(spark, {"status": " payed "}), CLAIMS, refs(spark))
    [row] = quarantine.collect()
    assert row.status == " payed "  # exactly as received, not trimmed or upper-cased


def test_no_row_is_lost(spark):
    df = bronze_claims(spark, {}, {"member_id": None}, {"status": "X"}, {})
    valid, quarantine = validate(df, CLAIMS, refs(spark))
    assert valid.count() + quarantine.count() == df.count()


def test_rewriting_quarantine_for_a_batch_does_not_duplicate(spark, cfg):
    bad = bronze_claims(spark, {"status": "X"}, batch_id="batch_001")
    other = bronze_claims(spark, {"status": "Y"}, batch_id="batch_002")
    for df, batch in [(bad, "batch_001"), (other, "batch_002"), (bad, "batch_001")]:
        _, quarantine = validate(df, CLAIMS, refs(spark))
        write_quarantine(cfg, "claims", quarantine, batch)

    table = spark.read.format("delta").load(table_path(cfg, "silver", "claims_quarantine"))
    assert sorted(r._batch_id for r in table.collect()) == ["batch_001", "batch_002"]
