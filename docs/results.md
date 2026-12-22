# Results

Only numbers from actual runs. Data: `python -m data_generator.generate` (default 5,000 batch-1 claims, seed 42).

## Phase 2: Bronze + Silver DQ (run 2026-12-13, local)

### Bronze row counts (match the batch manifests)
| Batch | claims | members | providers |
|---|---|---|---|
| batch_001 | 5,000 | 1,000 | 100 |
| batch_002 | 1,458 | 150 | 17 |
| batch_001 rerun | skipped | skipped | skipped |

### Silver claims DQ (before dedupe)
| Batch | Bronze rows in | Passed DQ | Quarantined |
|---|---|---|---|
| batch_001 | 5,000 | 5,000 | 0 |
| batch_002 | 1,458 | 1,413 | 45 |
| batch_002 rerun | 1,458 | 1,413 | 45 (replaced, not duplicated) |

### batch_002 quarantine vs planted defects
| Reason | Planted | Quarantined |
|---|---|---|
| claim_id: is null | 5 | 5 |
| member_id: is null | 10 | 10 |
| provider_id: is null | 5 | 5 |
| member_id: not found in members | 10 | 10 |
| billed_amount: is negative | 10 | 10 |
| status: not an allowed value | 5 | 5 |
| **Total** | **45** | **45** |

The 10 planted "cleanable" statuses (`' paid'`, `'Pending '`) were fixed, not quarantined (quarantine total is exactly 45).

### Silver claims: dedupe + MERGE (run 2026-12-17, local, one incremental run picked up both batches)
| Batch | In | Quarantined | Duplicates removed | Merged | Inserted | Updated | Ignored (not newer) |
|---|---|---|---|---|---|---|---|
| batch_001 | 5,000 | 0 | 0 | 5,000 | 5,000 | 0 | 0 |
| batch_002 | 1,458 | 45 | 56 | 1,357 | 1,000 | 352 | 5 |

- 56 duplicates = 20 exact duplicates + 36 claims sent twice in the same file (manifest).
- 352 updated = 277 PENDING→PAID + 75 PENDING→DENIED (manifest). 5 ignored = the 5 stale resends.
- Second run: "nothing new in Bronze since the last run".

### `scripts/check_silver.py` (all OK)
| Check | Expected | Actual |
|---|---|---|
| total claims in Silver | 6,000 | 6,000 |
| duplicate claim_ids | 0 | 0 |
| batch-1 claims now PAID | 277 | 277 |
| batch-1 claims now DENIED | 75 | 75 |
| batch-1 claims moved back to PENDING | 0 | 0 |
| new claims from batch 2 | 1,000 | 1,000 |
| stale resends still settled | 5 | 5 |

Test suite: 27 passed (115.8s).

## Phase 3a: Silver members/providers + dim_date (run 2026-12-19, local)
| Dataset | Batch | In | Quarantined | Inserted | Updated |
|---|---|---|---|---|---|
| members | batch_001 | 1,000 | 0 | 1,000 | 0 |
| members | batch_002 | 150 | 0 | 100 | 50 (moved address; manifest: 50) |
| providers | batch_001 | 100 | 0 | 100 | 0 |
| providers | batch_002 | 17 | 2 (invalid NPI; manifest: 2) | 10 | 5 (changed specialty; manifest: 5) |

`dim_date`: 1,462 rows (1,461 days + Unknown). `scripts/check_silver.py`: 12/12 checks OK.
Test suite: 32 passed (146.5s on 2026-12-21).

## Databricks Gold (Free Edition, serverless; output provided 2026-12-21)

Row counts queried in the Databricks workspace after running `databricks/Bronze.py` → `Silver.py` → `Gold.py`:

| Table | Total rows | Current rows |
|---|---|---|
| dim_member | 1,150 | 1,100 |
| dim_provider | 115 | 110 |
| dim_date | 1,462 | – |
| fact_claims | 6,000 | – |

How these tie back to the manifests and to Silver:
- dim_member: 1,100 members (1,000 batch 1 + 100 new) + 50 address changes = 1,150 versions; 1,100 current.
- dim_provider: 110 valid providers (100 + 10 new) + 5 specialty changes = 115 versions; 110 current.
  The 2 invalid-NPI providers are quarantined in Silver, so they never reach the dimension.
- dim_date: 1,461 days (2024-01-01 to 2027-12-31) + 1 Unknown row. Same as the local build.
- fact_claims: 6,000 = Silver claims (one row per claim, latest status), as the Gold reconciliation requires.

## Batch 3: second incremental batch (run 2026-12-22, local)

`python -m data_generator.generate --only-batch 3` wrote only `batch_003` files. The MD5 of every
batch_001 and batch_002 file (and their manifests) was the same before and after.

| Dataset | Bronze in | Quarantined | Duplicates removed | Merged | Inserted | Updated | Ignored (not newer) |
|---|---|---|---|---|---|---|---|
| claims | 423 | 10 | 10 | 403 | 300 | 100 | 3 |
| members | 50 | 0 | 0 | 50 | 30 | 20 | 0 |
| providers | 8 | 0 | 0 | 8 | 5 | 3 | 0 |

How these tie back to the manifest (`batch_003.json`):
- claims: 423 = 100 settlements + 300 new + 10 exact duplicates + 3 stale resends + 10 defects.
  100 updated = 88 PENDING→PAID + 12 PENDING→DENIED. 3 ignored = the 3 stale resends.
- members: 20 updated = 5 who also moved in batch 2 (now 3 versions in Bronze) + 15 first-time moves.
- Rerun of Bronze batch_003: skipped (already loaded). Rerun of Silver: "nothing new in Bronze".

### batch_003 quarantine vs planted defects (`check_quarantine --batch batch_003`, PASSED)
| Reason | Planted | Quarantined |
|---|---|---|
| claim_id: is null | 1 | 1 |
| member_id: is null | 2 | 2 |
| provider_id: is null | 1 | 1 |
| member_id: not found in members | 2 | 2 |
| billed_amount: is negative | 2 | 2 |
| status: not an allowed value | 2 | 2 |
| **Total** | **10** | **10** |

`check_quarantine --batch batch_002` still passes (45/45): batch 3 didn't touch batch 2's quarantine.

### `scripts/check_silver.py` after batch 3 (19/19 OK)
| Check | Expected | Actual |
|---|---|---|
| total claims in Silver | 6,300 | 6,300 |
| duplicate claim_ids | 0 | 0 |
| batch-3 settlements now PAID | 88 | 88 |
| batch-3 settlements now DENIED | 12 | 12 |
| new claims from batch 3 | 300 | 300 |
| batch-3 stale resends still settled | 3 | 3 |
| members in Silver | 1,130 | 1,130 |
| members updated by batch 2 (still on that version) | 45 | 45 |
| members updated by batch 3 | 20 | 20 |
| members with 3 versions in Bronze | 5 | 5 |
| providers in Silver | 115 | 115 |
| providers updated by batch 3 | 3 | 3 |

The batch-1/batch-2 checks (277 PAID, 75 DENIED, 1,000 new, 5 stale) are unchanged.
45 = batch 2's 50 movers minus the 5 who moved again in batch 3.
Test suite: 38 passed (127.6s).
