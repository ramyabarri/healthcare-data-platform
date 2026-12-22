"""Generate synthetic healthcare source files for up to three batches.

Batch 1 = initial load (clean). Batch 2 = a later extract containing new rows,
updates to existing rows, and deliberately planted data problems.
Batch 3 = a small follow-up extract (members, providers, claims only): more
address changes (some members get a 3rd version), settlements, new rows, defects.

Every planted problem is counted in a manifest (data/landing/_manifests/),
so later we can check the pipeline caught exactly what it should have.

Run from the repo root:
    python -m data_generator.generate                # default: 5,000 batch-1 claims
    python -m data_generator.generate --claims 100000
    python -m data_generator.generate --only-batch 3   # add batch 3, leave 1 + 2 alone

Batch 3 is built from the in-memory state after batch 2: the generator replays
batches 1 and 2 with the same seed (without writing them), then continues with
the same random generator. So batch 3's IDs line up with the files already on disk.
"""
import argparse
import csv
import json
import random
import shutil
from datetime import date, datetime, timedelta
from pathlib import Path

from faker import Faker

from data_generator import reference_data as ref
from src.common.config import load_config

# Fixed dates (not "today") so the same seed always produces the same files.
BATCH_1_START = datetime(2026, 1, 1)
BATCH_1_END = datetime(2026, 6, 30, 23, 59, 59)
BATCH_2_START = datetime(2026, 7, 1)
BATCH_2_END = datetime(2026, 7, 14, 23, 59, 59)
BATCH_3_START = datetime(2026, 7, 15)
BATCH_3_END = datetime(2026, 7, 31, 23, 59, 59)

# Share of batch-2 new claims that get each problem. Each bad row has exactly
# ONE problem, so the manifest counts are exact and easy to verify.
CLAIM_DEFECT_RATES = {
    "null_claim_id": 0.005,
    "null_member_id": 0.01,
    "null_provider_id": 0.005,
    "orphan_member_id": 0.01,       # member_id that doesn't exist in members
    "negative_billed_amount": 0.01,
    "invalid_status": 0.005,
}
CLAIM_EXACT_DUPLICATE_RATE = 0.02     # same row sent twice
CLAIM_STALE_RESEND_RATE = 0.005       # an OLD version of a claim re-sent after a newer one
CLAIM_CLEANABLE_STATUS_RATE = 0.01    # ' paid' / 'Pending ' -> fixable, should NOT be quarantined
PAYMENT_DEFECT_RATES = {"orphan_claim_id": 0.01, "negative_amount": 0.01}
PAYMENT_EXACT_DUPLICATE_RATE = 0.02

# Batch 3 uses fixed counts (not rates): small, and every number is exact.
B3_MEMBERS_MOVED_AGAIN = 5      # moved in batch 2 too -> their 3rd SCD2 version
B3_MEMBERS_MOVED_FIRST = 15     # first address change
B3_NEW_MEMBERS = 30
B3_PROVIDERS_CHANGED = 3
B3_NEW_PROVIDERS = 5
B3_CLAIMS_SETTLED = 100         # still PENDING after batch 2, settle in batch 3
B3_NEW_CLAIMS = 300
B3_EXACT_DUPLICATES = 10
B3_STALE_RESENDS = 3
B3_DEFECTS = {                  # 10 rows, exactly one problem each
    "null_claim_id": 1,
    "null_member_id": 2,
    "null_provider_id": 1,
    "orphan_member_id": 2,
    "negative_billed_amount": 2,
    "invalid_status": 2,
}

# Columns in the order they're written to the files
MEMBER_COLS = ["member_id", "first_name", "last_name", "date_of_birth", "gender",
               "city", "state", "zip_code", "last_updated_ts"]
PROVIDER_COLS = ["provider_id", "npi", "provider_name", "specialty", "city", "state",
                 "last_updated_ts"]
POLICY_COLS = ["policy_id", "member_id", "plan_type", "coverage_start", "coverage_end",
               "monthly_premium", "last_updated_ts"]
CLAIM_COLS = ["claim_id", "member_id", "provider_id", "policy_id", "service_date",
              "submitted_date", "diagnosis_code", "procedure_code", "billed_amount",
              "paid_amount", "status", "denial_reason", "last_updated_ts"]
PAYMENT_COLS = ["payment_id", "claim_id", "payment_date", "payment_amount",
                "payment_method", "last_updated_ts"]


# ---------------------------------------------------------------- helpers
def ts(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def rand_ts(rng: random.Random, start: datetime, end: datetime) -> datetime:
    return start + timedelta(seconds=rng.randint(0, int((end - start).total_seconds())))


def rand_date(rng: random.Random, start: date, end: date) -> date:
    return start + timedelta(days=rng.randint(0, (end - start).days))


def count_for(rate: float, base: int) -> int:
    return max(1, round(rate * base))


def npi_with_check_digit(base9: str) -> str:
    """Real NPIs end in a Luhn check digit (computed with the '80840' prefix).

    Generating valid ones lets Silver apply a genuine 'valid ID' rule.
    """
    digits = [int(d) for d in "80840" + base9]
    total = 0
    for i, d in enumerate(reversed(digits)):
        if i % 2 == 0:  # double every second digit, starting from the right
            d *= 2
            if d > 9:
                d -= 9
        total += d
    return base9 + str((10 - total % 10) % 10)


# ---------------------------------------------------------------- entities
def make_member(fake, rng, n, updated):
    return {
        "member_id": f"M{n:07d}",
        "first_name": fake.first_name(),
        "last_name": fake.last_name(),
        "date_of_birth": rand_date(rng, date(1936, 1, 1), date(2025, 12, 31)).isoformat(),
        "gender": rng.choices(["F", "M", "U"], weights=[49, 49, 2])[0],
        "city": fake.city(),
        "state": fake.state_abbr(),
        "zip_code": fake.zipcode(),
        "last_updated_ts": ts(updated),
    }


def make_provider(fake, rng, n, updated):
    return {
        "provider_id": f"P{n:06d}",
        "npi": npi_with_check_digit(f"{rng.randint(100_000_000, 299_999_999)}"),
        "provider_name": f"Dr. {fake.first_name()} {fake.last_name()}",
        "specialty": rng.choice(ref.SPECIALTIES),
        "city": fake.city(),
        "state": fake.state_abbr(),
        "last_updated_ts": ts(updated),
    }


def make_policy(rng, n, member_id, coverage_start, updated):
    plan = rng.choice(list(ref.PLAN_TYPES))
    low, high = ref.PLAN_TYPES[plan]
    return {
        "policy_id": f"POL{n:07d}",
        "member_id": member_id,
        "plan_type": plan,
        "coverage_start": coverage_start.isoformat(),
        "coverage_end": None,  # open-ended = currently active
        "monthly_premium": f"{rng.uniform(low, high):.2f}",
        "last_updated_ts": ts(updated),
    }


def make_claim_life(rng, n, member, policy_id, provider_id, submit_from, submit_to):
    """A claim's whole lifecycle: submitted as PENDING, later settled as PAID or DENIED.

    Which version a batch contains depends on that batch's extract time.
    """
    submitted = rand_ts(rng, submit_from, submit_to)
    billed = round(min(max(rng.lognormvariate(5.5, 1.0), 20), 25_000), 2)
    outcome = "PAID" if rng.random() < 0.8 else "DENIED"
    return {
        "claim_id": f"CLM{n:08d}",
        "member_id": member,
        "provider_id": provider_id,
        "policy_id": policy_id,
        "service_date": (submitted.date() - timedelta(days=rng.randint(0, 14))).isoformat(),
        "submitted": submitted,
        "diagnosis_code": rng.choice(ref.DIAGNOSIS_CODES),
        "procedure_code": rng.choice(ref.PROCEDURE_CODES),
        "billed_amount": billed,
        "outcome": outcome,
        "paid_amount": round(billed * rng.uniform(0.5, 0.95), 2) if outcome == "PAID" else 0.0,
        "denial_reason": rng.choice(ref.DENIAL_REASONS) if outcome == "DENIED" else None,
        "settled": submitted + timedelta(days=rng.randint(3, 60), seconds=rng.randint(0, 86_399)),
    }


def claim_row(life, as_of):
    """The row a source system would send for this claim at time `as_of`."""
    settled = life["settled"] <= as_of
    return {
        "claim_id": life["claim_id"],
        "member_id": life["member_id"],
        "provider_id": life["provider_id"],
        "policy_id": life["policy_id"],
        "service_date": life["service_date"],
        "submitted_date": life["submitted"].date().isoformat(),
        "diagnosis_code": life["diagnosis_code"],
        "procedure_code": life["procedure_code"],
        "billed_amount": f"{life['billed_amount']:.2f}",
        "paid_amount": f"{life['paid_amount']:.2f}" if settled else None,
        "status": life["outcome"] if settled else "PENDING",
        "denial_reason": life["denial_reason"] if settled else None,
        "last_updated_ts": ts(life["settled"] if settled else life["submitted"]),
    }


def payment_row(rng, n, life):
    return {
        "payment_id": f"PAY{n:08d}",
        "claim_id": life["claim_id"],
        "payment_date": life["settled"].date().isoformat(),
        "payment_amount": f"{life['paid_amount']:.2f}",
        "payment_method": rng.choices(ref.PAYMENT_METHODS, weights=[80, 20])[0],
        "last_updated_ts": ts(life["settled"]),
    }


# ---------------------------------------------------------------- writers
def write_csv(path: Path, cols, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        w.writerows(rows)  # None is written as an empty field


def write_jsonl(path: Path, rows):
    # Claims arrive as JSON lines (one JSON object per line) to show that the
    # ingestion code handles more than one source format.
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")


CSV_FILES = {"members": MEMBER_COLS, "providers": PROVIDER_COLS,
             "policies": POLICY_COLS, "payments": PAYMENT_COLS}


def write_batch(landing: Path, batch: int, data: dict, manifest: dict):
    """Write the datasets in `data` (a batch may hold only some of them) + its manifest."""
    folder = f"batch_{batch:03d}"
    for name, rows in data.items():
        if name == "claims":
            write_jsonl(landing / "claims" / folder / "claims.json", rows)
        else:
            write_csv(landing / name / folder / f"{name}.csv", CSV_FILES[name], rows)
    manifest["row_counts"] = {k: len(v) for k, v in data.items()}
    path = landing / "_manifests" / f"{folder}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(manifest, indent=2))


# ---------------------------------------------------------------- batches
def plant_claim_defect(rng, r, kind, k, orphan_base):
    """Give a (PENDING) claim row exactly one problem of the given kind."""
    if kind == "null_claim_id":
        r["claim_id"] = None
    elif kind == "null_member_id":
        r["member_id"] = None
    elif kind == "null_provider_id":
        r["provider_id"] = None
    elif kind == "orphan_member_id":
        r["member_id"] = f"M{orphan_base + k:07d}"
    elif kind == "negative_billed_amount":
        r["billed_amount"] = f"-{r['billed_amount']}"
    elif kind == "invalid_status":
        r["status"] = rng.choice(ref.INVALID_STATUSES)


def generate(n_claims: int, seed: int, landing: Path, batches=(1, 2)):
    """Build the batches in order and write the ones listed in `batches`.

    Batches are always BUILT in order (1, then 2, then 3) because each one
    continues the random sequence of the one before. Skipping the write of a
    batch doesn't change what the next batch contains.
    """
    rng = random.Random(seed)
    fake = Faker("en_US")
    fake.seed_instance(seed)

    n_members = max(50, n_claims // 5)
    n_providers = max(20, n_claims // 50)

    # ---------------- Batch 1: initial load, clean
    b1_ts = lambda: rand_ts(rng, BATCH_1_START, BATCH_1_END)
    members = [make_member(fake, rng, i, b1_ts()) for i in range(1, n_members + 1)]
    providers = [make_provider(fake, rng, i, b1_ts()) for i in range(1, n_providers + 1)]
    policies = [
        make_policy(rng, i, m["member_id"],
                    rand_date(rng, date(2024, 1, 1), date(2025, 12, 1)).replace(day=1), b1_ts())
        for i, m in enumerate(members, start=1)
    ]
    policy_of = {p["member_id"]: p["policy_id"] for p in policies}

    def random_claim(n, member_pool, provider_pool, start, end):
        m = rng.choice(member_pool)["member_id"]
        return make_claim_life(rng, n, m, policy_of[m], rng.choice(provider_pool)["provider_id"],
                               start, end)

    b1_lives = [random_claim(i, members, providers, BATCH_1_START, BATCH_1_END)
                for i in range(1, n_claims + 1)]
    b1_claims = [claim_row(c, BATCH_1_END) for c in b1_lives]

    pay_seq = 0
    b1_payments = []
    for c in b1_lives:
        if c["outcome"] == "PAID" and c["settled"] <= BATCH_1_END:
            pay_seq += 1
            b1_payments.append(payment_row(rng, pay_seq, c))

    status_counts = {s: sum(r["status"] == s for r in b1_claims) for s in ("PENDING", "PAID", "DENIED")}
    if 1 in batches:
            write_batch(landing, 1, {"members": members, "providers": providers, "policies": policies,
                                 "claims": b1_claims, "payments": b1_payments},
                    {"batch": 1, "extract_window": [ts(BATCH_1_START), ts(BATCH_1_END)],
                     "claims": {"status_counts": status_counts}})

    # ---------------- Batch 2: changes + new rows + planted problems
    b2_ts = lambda: rand_ts(rng, BATCH_2_START, BATCH_2_END)

    # Dimension changes. These drive SCD2 in Gold: the same member/provider ID
    # arrives again with different attributes.
    moved = rng.sample(members, count_for(0.05, n_members))
    b2_members = [{**m, "city": fake.city(), "state": fake.state_abbr(),
                   "zip_code": fake.zipcode(), "last_updated_ts": ts(b2_ts())} for m in moved]
    new_members = [make_member(fake, rng, i, b2_ts())
                   for i in range(n_members + 1, n_members + count_for(0.10, n_members) + 1)]
    b2_members += new_members

    changed_prov = rng.sample(providers, count_for(0.05, n_providers))
    b2_providers = [{**p, "specialty": rng.choice([s for s in ref.SPECIALTIES if s != p["specialty"]]),
                     "last_updated_ts": ts(b2_ts())} for p in changed_prov]
    next_prov = n_providers + 1
    new_providers = [make_provider(fake, rng, i, b2_ts())
                     for i in range(next_prov, next_prov + count_for(0.10, n_providers))]
    b2_providers += new_providers
    # Providers with a broken NPI check digit. No claims reference them, so
    # quarantining them doesn't cascade into claim failures.
    bad_npi = []
    for i in range(count_for(0.02, n_providers)):
        p = make_provider(fake, rng, next_prov + len(new_providers) + i, b2_ts())
        p["npi"] = p["npi"][:-1] + str((int(p["npi"][-1]) + 1) % 10)
        bad_npi.append(p)
    b2_providers += bad_npi

    replanned = rng.sample(policies, count_for(0.03, n_members))
    b2_policies = [{**p, "plan_type": rng.choice([t for t in ref.PLAN_TYPES if t != p["plan_type"]]),
                    "last_updated_ts": ts(b2_ts())} for p in replanned]
    new_policies = [make_policy(rng, int(m["member_id"][1:]), m["member_id"], date(2026, 6, 1), b2_ts())
                    for m in new_members]
    b2_policies += new_policies
    policy_of.update({p["member_id"]: p["policy_id"] for p in new_policies})

    # Claims
    b2_claims, b2_payments = [], []
    updates = {"PENDING->PAID": 0, "PENDING->DENIED": 0}

    # 1) Late-arriving updates: claims PENDING in batch 1 that settled during batch 2
    for c in b1_lives:
        if BATCH_1_END < c["settled"] <= BATCH_2_END:
            b2_claims.append(claim_row(c, BATCH_2_END))
            updates[f"PENDING->{c['outcome']}"] += 1
            if c["outcome"] == "PAID":
                pay_seq += 1
                b2_payments.append(payment_row(rng, pay_seq, c))

    # 2) New claims. If one was submitted AND settled within this batch, half the
    #    time the source sends both versions (PENDING then final) in the same file.
    n_new = count_for(0.20, n_claims)
    all_members, all_providers = members + new_members, providers + new_providers
    claim_seq = n_claims
    multi_version = 0
    single_version_rows = []  # rows we can safely duplicate or mess up later
    b2_lives = []             # kept so batch 3 can settle the ones still PENDING
    for _ in range(n_new):
        claim_seq += 1
        c = random_claim(claim_seq, all_members, all_providers, BATCH_2_START, BATCH_2_END)
        b2_lives.append(c)
        final = claim_row(c, BATCH_2_END)
        if final["status"] != "PENDING" and rng.random() < 0.5:
            b2_claims.append(claim_row(c, c["submitted"]))  # earlier PENDING version
            multi_version += 1
        else:
            single_version_rows.append(final)
        b2_claims.append(final)
        if final["status"] == "PAID":
            pay_seq += 1
            b2_payments.append(payment_row(rng, pay_seq, c))

    # 3) Fixable formatting: status in the wrong case or with spaces. Silver should
    #    clean these (trim + upper), not reject them.
    pool = rng.sample(single_version_rows, len(single_version_rows))
    cleanable = pool[:count_for(CLAIM_CLEANABLE_STATUS_RATE, n_new)]
    for r in cleanable:
        r["status"] = rng.choice([f" {r['status'].lower()}", f"{r['status'].title()} "])

    # 4) Exact duplicates: the same row delivered twice (e.g. a retried file transfer)
    dup_source = pool[len(cleanable):len(cleanable) + count_for(CLAIM_EXACT_DUPLICATE_RATE, n_new)]
    b2_claims += [dict(r) for r in dup_source]

    # 5) Stale resend: an OLD version (PENDING) of a claim that batch 1 already
    #    delivered as PAID/DENIED. Gold must not move it back to PENDING.
    settled_b1 = [c for c in b1_lives if c["settled"] <= BATCH_1_END]
    stale = rng.sample(settled_b1, count_for(CLAIM_STALE_RESEND_RATE, n_new))
    b2_claims += [claim_row(c, c["submitted"]) for c in stale]

    # 6) Defective rows: fresh PENDING claims with exactly one problem each
    defects = {}
    for kind, rate in CLAIM_DEFECT_RATES.items():
        ids = []
        for k in range(count_for(rate, n_new)):
            claim_seq += 1
            c = random_claim(claim_seq, all_members, all_providers, BATCH_2_START, BATCH_2_END)
            r = claim_row(c, c["submitted"])  # PENDING, so no payment is generated
            plant_claim_defect(rng, r, kind, k, orphan_base=9_000_000)
            b2_claims.append(r)
            ids.append(r["claim_id"])
        defects[kind] = {"count": len(ids), "claim_ids": [i for i in ids if i]}

    # Payment problems
    paid_rows = list(b2_payments)
    pay_dups = rng.sample(paid_rows, count_for(PAYMENT_EXACT_DUPLICATE_RATE, len(paid_rows)))
    b2_payments += [dict(r) for r in pay_dups]
    pay_defects = {}
    for kind, rate in PAYMENT_DEFECT_RATES.items():
        ids = []
        for k in range(count_for(rate, len(paid_rows))):
            pay_seq += 1
            r = {**rng.choice(paid_rows), "payment_id": f"PAY{pay_seq:08d}"}
            if kind == "orphan_claim_id":
                r["claim_id"] = f"CLM{90_000_000 + k:08d}"
            else:
                r["payment_amount"] = f"-{r['payment_amount']}"
            b2_payments.append(r)
            ids.append(r["payment_id"])
        pay_defects[kind] = {"count": len(ids), "payment_ids": ids}

    # Shuffle so problems aren't conveniently grouped at the end of the file
    for rows in (b2_members, b2_providers, b2_policies, b2_claims, b2_payments):
        rng.shuffle(rows)

    if 2 in batches:
        write_batch(landing, 2, {"members": b2_members, "providers": b2_providers,
                                 "policies": b2_policies, "claims": b2_claims, "payments": b2_payments},
                    {"batch": 2, "extract_window": [ts(BATCH_2_START), ts(BATCH_2_END)],
                     "members": {"changed_address": len(moved), "new": len(new_members)},
                     "providers": {"changed_specialty": len(changed_prov), "new_valid": len(new_providers),
                                   "invalid_npi": {"count": len(bad_npi),
                                                   "provider_ids": [p["provider_id"] for p in bad_npi]}},
                     "policies": {"changed_plan": len(replanned), "new": len(new_policies)},
                     "claims": {"status_updates_from_batch_1": updates,
                                "new_claims": n_new,
                                "new_claims_with_two_versions_in_file": multi_version,
                                "cleanable_status_format": len(cleanable),
                                "exact_duplicates": len(dup_source),
                                "stale_resends": {"count": len(stale),
                                                  "claim_ids": [c["claim_id"] for c in stale]},
                                "defects": defects},
                     "payments": {"exact_duplicates": len(pay_dups), "defects": pay_defects}})

    if 3 not in batches:
        return

    # ---------------- Batch 3: small follow-up extract (members, providers, claims)
    # Everything below continues from the state after batch 2. Policies and
    # payments are not generated for batch 3.
    b3_ts = lambda: rand_ts(rng, BATCH_3_START, BATCH_3_END)

    # Members. Start from each member's LATEST version, so a member who moved in
    # batch 2 keeps that version's other attributes and only the address changes.
    latest_member = {m["member_id"]: m for m in members}
    latest_member.update({m["member_id"]: m for m in b2_members})
    moved_b2_ids = sorted(m["member_id"] for m in moved)
    never_moved_ids = sorted(m["member_id"] for m in members if m["member_id"] not in set(moved_b2_ids))
    again_ids = sorted(rng.sample(moved_b2_ids, B3_MEMBERS_MOVED_AGAIN))
    first_ids = sorted(rng.sample(never_moved_ids, B3_MEMBERS_MOVED_FIRST))
    b3_members = [{**latest_member[i], "city": fake.city(), "state": fake.state_abbr(),
                   "zip_code": fake.zipcode(), "last_updated_ts": ts(b3_ts())}
                  for i in again_ids + first_ids]
    first_new_member = n_members + len(new_members) + 1
    b3_new_members = [make_member(fake, rng, i, b3_ts())
                      for i in range(first_new_member, first_new_member + B3_NEW_MEMBERS)]
    b3_members += b3_new_members

    # Providers: specialty changes on batch-1 providers that batch 2 didn't change
    changed_b2_ids = {p["provider_id"] for p in changed_prov}
    b3_changed_prov = rng.sample([p for p in providers if p["provider_id"] not in changed_b2_ids],
                                 B3_PROVIDERS_CHANGED)
    b3_providers = [{**p, "specialty": rng.choice([s for s in ref.SPECIALTIES if s != p["specialty"]]),
                     "last_updated_ts": ts(b3_ts())} for p in b3_changed_prov]
    first_new_prov = next_prov + len(new_providers) + len(bad_npi)  # after batch 2's bad-NPI IDs
    b3_new_providers = [make_provider(fake, rng, i, b3_ts())
                        for i in range(first_new_prov, first_new_prov + B3_NEW_PROVIDERS)]
    b3_providers += b3_new_providers

    b3_claims = []

    # 1) Late-arriving updates: claims still PENDING after batch 2 settle now.
    #    We pick exactly B3_CLAIMS_SETTLED of them and move their settle time into
    #    this window, so the count is exact.
    still_pending = [c for c in b1_lives + b2_lives if c["settled"] > BATCH_2_END]
    if len(still_pending) < B3_CLAIMS_SETTLED:
        raise ValueError(f"only {len(still_pending)} PENDING claims to settle; use more --claims")
    settled_now = rng.sample(still_pending, B3_CLAIMS_SETTLED)
    for c in settled_now:
        c["settled"] = b3_ts()
        b3_claims.append(claim_row(c, BATCH_3_END))
    settled_ids = {o: sorted(c["claim_id"] for c in settled_now if c["outcome"] == o)
                   for o in ("PAID", "DENIED")}

    # 2) New claims: one row each, as of the end of the window
    b3_members_with_policy = members + new_members   # no batch-3 policies, so no new members
    b3_all_providers = providers + new_providers + b3_new_providers
    new_rows = []
    for _ in range(B3_NEW_CLAIMS):
        claim_seq += 1
        c = random_claim(claim_seq, b3_members_with_policy, b3_all_providers,
                         BATCH_3_START, BATCH_3_END)
        new_rows.append(claim_row(c, BATCH_3_END))
    b3_claims += new_rows
    new_status = {s: sum(r["status"] == s for r in new_rows) for s in ("PENDING", "PAID", "DENIED")}

    # 3) Exact duplicates of new rows
    b3_dups = rng.sample(new_rows, B3_EXACT_DUPLICATES)
    b3_claims += [dict(r) for r in b3_dups]

    # 4) Stale resends: the old PENDING version of claims settled in batch 1
    #    (not the ones batch 2 already resent)
    stale_b2_ids = {c["claim_id"] for c in stale}
    b3_stale = rng.sample([c for c in settled_b1 if c["claim_id"] not in stale_b2_ids],
                          B3_STALE_RESENDS)
    b3_claims += [claim_row(c, c["submitted"]) for c in b3_stale]

    # 5) Defective rows (different orphan IDs from batch 2's, so they're easy to tell apart)
    b3_defects = {}
    for kind, n in B3_DEFECTS.items():
        ids = []
        for k in range(n):
            claim_seq += 1
            c = random_claim(claim_seq, b3_members_with_policy, b3_all_providers,
                             BATCH_3_START, BATCH_3_END)
            r = claim_row(c, c["submitted"])
            plant_claim_defect(rng, r, kind, k, orphan_base=9_100_000)
            b3_claims.append(r)
            ids.append(r["claim_id"])
        b3_defects[kind] = {"count": len(ids), "claim_ids": [i for i in ids if i]}

    for rows in (b3_members, b3_providers, b3_claims):
        rng.shuffle(rows)

    write_batch(landing, 3, {"members": b3_members, "providers": b3_providers, "claims": b3_claims},
                {"batch": 3, "extract_window": [ts(BATCH_3_START), ts(BATCH_3_END)],
                 "datasets_not_in_batch": ["policies", "payments"],
                 "members": {"changed_address": len(again_ids) + len(first_ids),
                             "changed_address_again": {"count": len(again_ids),
                                                       "member_ids": again_ids},
                             "changed_address_first_time": {"count": len(first_ids),
                                                            "member_ids": first_ids},
                             "new": len(b3_new_members),
                             "new_member_ids": [m["member_id"] for m in b3_new_members]},
                 "providers": {"changed_specialty": {"count": len(b3_changed_prov),
                                                     "provider_ids": sorted(p["provider_id"] for p in b3_changed_prov)},
                               "new_valid": len(b3_new_providers),
                               "new_provider_ids": [p["provider_id"] for p in b3_new_providers]},
                 "claims": {"status_updates_from_earlier_batches": {
                                "PENDING->PAID": {"count": len(settled_ids["PAID"]),
                                                  "claim_ids": settled_ids["PAID"]},
                                "PENDING->DENIED": {"count": len(settled_ids["DENIED"]),
                                                    "claim_ids": settled_ids["DENIED"]}},
                            "new_claims": len(new_rows),
                            "new_claims_status_counts": new_status,
                            "exact_duplicates": {"count": len(b3_dups),
                                                 "claim_ids": sorted(r["claim_id"] for r in b3_dups)},
                            "stale_resends": {"count": len(b3_stale),
                                              "claim_ids": sorted(c["claim_id"] for c in b3_stale)},
                            "defects": b3_defects}})


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--claims", type=int, default=5_000, help="number of batch-1 claims")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--only-batch", type=int, choices=[1, 2, 3],
                        help="write only this batch; other batches' files are left untouched")
    args = parser.parse_args()

    landing = Path(load_config()["paths"]["landing"])
    if args.only_batch:
        written = (args.only_batch,)
    else:
        written = (1, 2)
        shutil.rmtree(landing, ignore_errors=True)  # regenerate from scratch: same seed = same files
    generate(args.claims, args.seed, landing, batches=written)

    for b in written:
        m = json.loads((landing / "_manifests" / f"batch_{b:03d}.json").read_text())
        print(f"\nBatch {b} row counts: {m['row_counts']}")
    print(f"\nFiles written to {landing}")
    print(f"Manifests (what was planted): {landing / '_manifests'}")


if __name__ == "__main__":
    main()
