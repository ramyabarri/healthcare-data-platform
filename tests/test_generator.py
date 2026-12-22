"""Batch 3 of the data generator: it must not change batches 1-2, and its manifest
must match what is actually in the files."""
import csv
import hashlib
import json
from collections import Counter

import pytest

from data_generator.generate import generate

N_CLAIMS = 1_000  # small but big enough to have 100 still-PENDING claims to settle


def file_hashes(landing, batch):
    return {p.relative_to(landing): hashlib.md5(p.read_bytes()).hexdigest()
            for p in landing.rglob(f"*{batch}*") if p.is_file()}


def read_rows(landing, dataset, batch):
    folder = landing / dataset / batch
    if dataset == "claims":
        return [json.loads(l) for l in (folder / "claims.json").read_text().splitlines()]
    with open(folder / f"{dataset}.csv") as f:
        return list(csv.DictReader(f))


@pytest.fixture(scope="module")
def landing(tmp_path_factory):
    path = tmp_path_factory.mktemp("landing")
    generate(N_CLAIMS, 42, path, batches=(1, 2, 3))
    return path


@pytest.fixture(scope="module")
def m3(landing):
    return json.loads((landing / "_manifests" / "batch_003.json").read_text())


def test_batch_3_does_not_change_batches_1_and_2(tmp_path, landing):
    only_1_2 = tmp_path / "only_1_2"
    generate(N_CLAIMS, 42, only_1_2, batches=(1, 2))
    for b in ("batch_001", "batch_002"):
        assert file_hashes(only_1_2, b) == file_hashes(landing, b)


def test_only_batch_3_writes_nothing_else(tmp_path, landing):
    out = tmp_path / "only_3"
    generate(N_CLAIMS, 42, out, batches=(3,))
    written = sorted(str(p.relative_to(out)) for p in out.rglob("*") if p.is_file())
    assert written == ["_manifests/batch_003.json", "claims/batch_003/claims.json",
                       "members/batch_003/members.csv", "providers/batch_003/providers.csv"]
    assert file_hashes(out, "batch_003") == file_hashes(landing, "batch_003")  # deterministic


def test_members(landing, m3):
    rows = read_rows(landing, "members", "batch_003")
    earlier = {r["member_id"] for b in ("batch_001", "batch_002") for r in read_rows(landing, "members", b)}
    again = m3["members"]["changed_address_again"]["member_ids"]
    first = m3["members"]["changed_address_first_time"]["member_ids"]
    assert len(again) >= 2 and len(again) + len(first) == 20
    assert m3["members"]["new"] == 30 and len(rows) == 50
    assert {r["member_id"] for r in rows} - earlier == set(m3["members"]["new_member_ids"])
    # "again" members: 3 versions in total, each with a newer timestamp
    all_rows = [r for b in ("batch_001", "batch_002", "batch_003") for r in read_rows(landing, "members", b)]
    for mid in again:
        versions = sorted(r["last_updated_ts"] for r in all_rows if r["member_id"] == mid)
        assert len(versions) == 3 and len(set(versions)) == 3


def test_providers(landing, m3):
    rows = read_rows(landing, "providers", "batch_003")
    b1 = {r["provider_id"]: r for r in read_rows(landing, "providers", "batch_001")}
    changed = m3["providers"]["changed_specialty"]["provider_ids"]
    assert len(changed) == 3 and m3["providers"]["new_valid"] == 5 and len(rows) == 8
    for r in rows:
        if r["provider_id"] in changed:
            assert r["specialty"] != b1[r["provider_id"]]["specialty"]
    # new provider IDs must not reuse any batch 1/2 ID (incl. batch 2's invalid-NPI ones)
    earlier = {r["provider_id"] for b in ("batch_001", "batch_002") for r in read_rows(landing, "providers", b)}
    assert not earlier & set(m3["providers"]["new_provider_ids"])


def test_claims_counts_match_manifest(landing, m3):
    c = m3["claims"]
    rows = read_rows(landing, "claims", "batch_003")
    upd = c["status_updates_from_earlier_batches"]
    n_settled = upd["PENDING->PAID"]["count"] + upd["PENDING->DENIED"]["count"]
    n_defects = sum(d["count"] for d in c["defects"].values())
    assert (n_settled, c["new_claims"], c["exact_duplicates"]["count"], c["stale_resends"]["count"],
            n_defects) == (100, 300, 10, 3, 10)
    assert len(rows) == m3["row_counts"]["claims"] == 100 + 300 + 10 + 3 + 10

    # settled claims: were PENDING in an earlier batch, now final with the right status
    earlier = [r for b in ("batch_001", "batch_002") for r in read_rows(landing, "claims", b)]
    status = lambda r: r["status"].strip().upper()  # batch 2 has ' pending' (cleanable, D8)
    pending_before = {r["claim_id"] for r in earlier if status(r) == "PENDING"}
    by_id = Counter(r["claim_id"] for r in rows)
    for outcome in ("PAID", "DENIED"):
        for cid in upd[f"PENDING->{outcome}"]["claim_ids"]:
            assert cid in pending_before
            assert [r["status"] for r in rows if r["claim_id"] == cid] == [outcome]

    # exact duplicates: those IDs appear twice, as identical rows
    for cid in c["exact_duplicates"]["claim_ids"]:
        twins = [r for r in rows if r["claim_id"] == cid]
        assert len(twins) == 2 and twins[0] == twins[1]
    assert sum(n == 2 for cid, n in by_id.items() if cid) == 10

    # stale resends: PENDING here, but an earlier batch already sent them settled
    settled_before = {r["claim_id"] for r in earlier if status(r) in ("PAID", "DENIED")}
    for cid in c["stale_resends"]["claim_ids"]:
        assert [r["status"] for r in rows if r["claim_id"] == cid] == ["PENDING"]
        assert cid in settled_before


def test_each_defect_row_has_exactly_one_problem(landing, m3):
    rows = read_rows(landing, "claims", "batch_003")
    known_members = {r["member_id"] for b in ("batch_001", "batch_002", "batch_003")
                     for r in read_rows(landing, "members", b)}

    def problems(r):
        return [name for name, bad in [
            ("null_claim_id", r["claim_id"] is None),
            ("null_member_id", r["member_id"] is None),
            ("null_provider_id", r["provider_id"] is None),
            ("orphan_member_id", r["member_id"] is not None and r["member_id"] not in known_members),
            ("negative_billed_amount", r["billed_amount"].startswith("-")),
            ("invalid_status", r["status"] not in ("PENDING", "PAID", "DENIED")),
        ] if bad]

    found = Counter()
    for r in rows:
        p = problems(r)
        assert len(p) <= 1, r
        found.update(p)
    assert found == {k: d["count"] for k, d in m3["claims"]["defects"].items()}
