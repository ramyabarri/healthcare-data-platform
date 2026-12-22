# Design Decisions

Each entry: the decision, alternatives considered, and why.

## D1. Pin PySpark 4.2.0 + delta-spark 4.4.1 + Java 17
- **Alternatives:** latest PySpark (4.3.0); Spark 3.5 + Delta 3.x.
- **Why:** delta-spark 4.4.1 (latest at 2026-11-01) declares `pyspark>=4.0.1,<=4.2.0`, and its JVM artifact
  `io.delta:delta-spark_4.2_2.13:4.4.1` is compiled against Spark 4.2.0. Delta plugs into Spark's
  internal query engine, so a version mismatch fails at runtime (`NoSuchMethodError`), not at install time.
  Spark 4 requires Java 17 or 21; 17 is the conservative LTS choice.
- **Verified by:** `pip check` clean, and `scripts/smoke_test.py` (write, MERGE, time travel) passing.

## D2. Isolated conda env `hdp` (Python 3.11) with JAVA_HOME scoped to it
- **Alternatives:** system Python (3.14, unsupported by PySpark 4.2), venv, setting JAVA_HOME in `~/.zshrc`.
- **Why:** keeps Java 17 and Python 3.11 from affecting other projects; no sudo needed.

## D3. Force Spark workers to use the driver's Python (`PYSPARK_PYTHON = sys.executable`)
- **Problem seen:** the first smoke test run failed with `PYTHON_VERSION_MISMATCH` (worker 3.14, driver 3.11)
  because Spark launches workers with `python3` from PATH, and Homebrew's bin precedes the conda env on this machine.
- **Why in code, not in shell config:** works for anyone who clones the repo, whatever their PATH order.
  It's skipped on Databricks, where the session already exists.

## D4. Environment config in YAML, selected by `HDP_ENV`
- **Alternatives:** hardcoded paths, `.env` files, CLI arguments.
- **Why:** the same code must run on a laptop and on Databricks; only `config/<env>.yaml` changes.
  `get_spark()` reuses an existing session (Databricks) instead of building one.

## D5. Project in its own repo at `~/Projects/healthcare-data-platform`
- **Why:** the original folder had a space in its path (which can become `%20` in Spark/Hadoop path URIs), and it sat inside a
  git repo spanning the whole home directory (which includes private files like `.aws/`).

## D6. Synthetic data with planted, counted problems (+ a manifest per batch)
- **Alternatives:** public datasets (e.g. CMS synthetic claims), clean Faker data.
- **Why:** real claims are PHI. Planting each problem in a known quantity (one problem per bad row) and recording
  it in `data/landing/_manifests/batch_00N.json` lets Silver's quarantine counts be checked against the
  truth instead of just eyeballed.
- **Deterministic:** fixed seed + fixed batch dates (not "today"), so reruns produce byte-identical files
  (verified with a checksum of all files across two runs).

## D7. Claims modelled as a lifecycle, not random statuses
- Each claim has a submitted time and a settle time. A batch contains the version that was true at its
  extract time. This naturally produces PENDING claims in batch 1 that become PAID/DENIED in batch 2
  (late-arriving updates), plus the edge cases: two versions of one claim in the same file, and a
  stale older version re-sent after a newer one (must not move a PAID claim back to PENDING).

## D8. "Cleanable" vs "invalid" values
- `' pending'` / `'Paid '` are formatting issues Silver should fix (trim + upper). `'PAYED'` / `'UNKNOWN'`
  are invalid and get quarantined. Rejecting fixable data loses good records; accepting invalid data
  pollutes Gold.

## D9. Mixed source formats (claims = JSON lines, others = CSV)
- Real sources vary. The format lives in the dataset config, so ingestion code is generic rather than per-table.

## D10. Dataset metadata in `config/datasets.yaml`, validated when loaded
- **Alternatives:** one ingestion script per table; metadata in a database table.
- **Why:** one generic code path for every dataset, and adding a dataset means adding a config entry, not writing code.
  `load_datasets()` checks that every key and DQ rule refers to a column in the schema,
  so a YAML typo stops the run before anything is written.
- **Money is `decimal(12,2)`, not `double`:** floating point can't represent 0.10 exactly, and those errors add up in totals.
  This is the same reason you'd use `NUMBER(12,2)` in Snowflake.
- **IDs like `zip_code` and `npi` are strings:** they can have leading zeros and are never used in maths.

## D11. `version_column` (which row is newer) is separate from the incremental watermark
- `last_updated_ts` decides which of two versions of the same claim wins in the MERGE.
- Deciding which Bronze rows are new for a Silver run is a different question (settled in step 2d).
  If we filtered on `last_updated_ts > last watermark`, the stale resends in batch 2 (older timestamps)
  would be silently skipped. Then source rows would no longer equal silver rows + quarantine rows, and reconciliation would break.

## D12. Run log written through a context manager (`with audit_step(...)`)
- **Alternatives:** call `log_run()` manually at the end of each step.
- **Why:** with manual logging, a step that crashes never reaches its log call, so failures go missing from the log.
  The `finally` block logs SUCCESS or FAILED every time, then re-raises the error so the pipeline still stops.
- **Explicit schema** on the log row: Delta rejects appends whose schema doesn't match the table,
  and type inference on a row with NULL counts would guess the wrong types.
- **Trade-off:** each step adds one tiny Parquet file to `run_log`. That's fine at this scale.
  A production log would be compacted with `OPTIMIZE` from time to time.

## D13. Bronze: every column as string, append-only, one generic `ingest()`
- **All strings:** values are kept exactly as received. If Bronze cast `billed_amount` to decimal, a value like `abc`
  would become NULL on read and the original value would be lost. Casting happens in Silver,
  where a failed cast can be quarantined with a reason. The schema is never inferred: inference can guess differently from one batch to the next.
- **Append-only:** Bronze is the full history of what was received (both versions of a changed member are kept),
  so Silver can always be rebuilt from it.
- **Metadata columns:** `_ingest_ts`, `_source_file` (from Spark's hidden `_metadata.file_path`, like Snowflake's
  `METADATA$FILENAME`), `_batch_id`.
- **No `mergeSchema`:** if the source adds a column, the write fails instead of the table schema changing silently.

## D14. CSV header names are checked (`enforceSchema: "false"`)
- **Found by testing:** with Spark's default (`enforceSchema=true`), a supplied schema is applied to CSV columns
  **by position** and the header is ignored. A file with header `b,a` loaded `b`'s values into `a` with no error.
- With `false`, a header that doesn't match the schema fails the read (`FAILED_READ_FILE`). The step is logged as FAILED.
  Covered by `test_csv_with_unexpected_header_fails_and_is_logged`. JSON isn't affected, because it matches fields by name.

## D15. Bronze idempotency: check Bronze itself for the `_batch_id`
- **Alternative:** a separate "loaded batches" control table.
- **Why:** there's only one source of truth. A control table can disagree with Bronze if a run crashes between
  writing data and updating the control table. A Delta append is atomic (all or nothing), so if any row of a batch exists, all of it does.
- **Trade-off:** it's a check per batch, not per file. If someone drops an extra file into an already-loaded batch folder,
  that file is skipped too. Batches are treated as immutable once delivered.
- **Verified:** batch_001, then batch_002, then batch_001 again. The third run logged SKIPPED for all 3 datasets, and the Bronze counts stayed the same.

## D16. `try_cast`, and a failed cast is a quarantine reason
- **Found by testing:** Spark 4 runs with ANSI mode on (`spark.sql.ansi.enabled=true`, also the default on Databricks).
  `cast('abc' AS decimal(12,2))` raises `CAST_INVALID_INPUT` and the **whole job fails** because of one bad value.
  Overflow fails too (`99999999999.99` → `NUMERIC_VALUE_OUT_OF_RANGE`).
- `try_cast` returns NULL instead, like Snowflake's `TRY_CAST`. A value that was **present but became NULL** is
  quarantined as `<col>: not a valid <type>`. So a bad value is never silently turned into NULL.

## D17. DQ design: config-driven rules, every failure reason kept, original values in quarantine
- Each rule produces "reason text or NULL". `array_compact(array(...))` keeps the failures, so a row
  with two problems shows both. Fixing only the first reason and rerunning would hide the second.
- Quarantine stores the **original Bronze values** (`_raw` captured before cleaning), so someone investigating sees
  exactly what was received (`' payed '`, not `PAYED`).
- A NULL `member_id` gets only `is null`, not also `not found in members`: one problem, one reason.
- **Referential checks read Bronze, for batches up to and including the current one.** Phase 2 has no Silver members yet.
  The batch cap stops a reprocessed batch_001 from accepting a member that first arrived in batch_002.
  Trade-off: a member row that's itself invalid would still count as "exists". When Silver members exists (Phase 4), switch to it.
- **Broadcast join** for the key lists: the small side is copied to every worker, so the large side isn't shuffled.

## D18. Quarantine is written with `replaceWhere` on `_batch_id`
- Works like `DELETE WHERE _batch_id = x` plus `INSERT`, in one transaction. Rerunning a batch replaces its quarantine rows
  instead of adding a second copy. Other batches are untouched (verified by test and by rerunning batch_002).

## D19. Local Spark binds to 127.0.0.1
- **Problem seen (2026-12-13):** Spark failed to start with `BindException: Can't assign requested address`. The Mac's
  hostname resolved to an old network address after a network change.
- Local mode only talks to itself, so `spark.driver.bindAddress` and `spark.driver.host` are set to localhost in
  `config/local.yaml`. Databricks reuses its existing session and never reads these settings.

## D20. Silver's incremental watermark = Bronze `_ingest_ts`, stored in `control/watermarks`
- **Alternatives:** the source's `last_updated_ts` (rejected in D11: stale resends would be skipped silently);
  passing `--batch` by hand (no automatic "what's new?").
- Each run picks up every Bronze batch loaded after the watermark and processes them **one at a time, oldest first**.
  The watermark moves after each batch succeeds, so a crash only loses progress on the batch that was running.
- **The watermark moves last.** A crash between the MERGE and the watermark update means that batch is processed again,
  which is safe because every write is idempotent. *At-least-once processing + idempotent writes gives the same result as exactly-once.*
  Tested by deleting the watermark table and rerunning: Silver and quarantine come out identical.
- **Stored as microseconds (a long), not a timestamp.** A timestamp collected into Python is converted to the laptop's
  local time zone (Dublin is UTC+1 in summer; seen in the 2c probe: `17:35` UTC came back as `18:35`).
  An integer can't shift with time zones.
- Like a Snowflake Stream's offset. The difference is that we store and move the offset ourselves.

## D21. Dedupe within the batch, then MERGE that only applies newer versions
- `row_number()` over `claim_id` ordered by `last_updated_ts DESC`, keep 1 (Snowflake: `QUALIFY`). This is needed because MERGE
  fails if two source rows match the same target row (Delta raises an error for that, like Snowflake's nondeterministic-merge error).
- `WHEN MATCHED AND s.last_updated_ts > t.last_updated_ts THEN UPDATE`:
  - a late-arriving PAID/DENIED replaces PENDING;
  - a stale resend (older version) is ignored;
  - reprocessing the same batch is a no-op (equal versions, no update).
- The first batch also goes through MERGE (into an empty table created from the schema), so there's one code path.
- **Known limitation:** two *different* rows with the same claim_id **and** the same `last_updated_ts` would pick
  one arbitrarily. The generator doesn't produce this case. A stricter design would quarantine such conflicts.
- Row accounting per batch: `rows_in = quarantined + duplicates removed + merged`, and
  `merged = inserted + updated + ignored (not newer)`. The MERGE numbers come from Delta's own commit metrics (`DESCRIBE HISTORY`).

## D22. Members and providers go through Silver via config only; NPI check without a UDF
- Adding them needed two DQ rules in `datasets.yaml` and **no pipeline code**. The generic design pays off here.
- `valid_npi`: an NPI is 10 digits whose check digit passes the Luhn algorithm on `"80840" + npi`.
  It's written with built-in column functions (`substring`, `try_cast`, arithmetic), **not a Python UDF**. A UDF sends
  every row from the JVM to a Python process and back, and Spark can't optimise inside it. Rule of thumb: use a UDF only when
  no built-in function can do the job.
- Result: the 2 planted invalid-NPI providers were quarantined; 5 specialty changes and 10 new providers merged.

## D23. Change Data Feed enabled on Silver tables
- Set when each Silver table is created (`delta.enableChangeDataFeed = true`). Delta then also records every
  inserted/updated row per commit, with its before and after values. This is the Delta equivalent of a Snowflake Stream.
- **Why:** Gold's SCD2 dimensions must see every version of a member, not just the latest. If Silver
  processes two batches before Gold runs, the current Silver snapshot alone would hide the in-between version.
  Each batch is a separate Silver commit, so the change feed keeps it.
- **Cost:** a little extra storage for the change files. Silver tables created earlier had to be rebuilt once.

## D24. `dim_date` is generated, keyed by an integer `yyyymmdd`, with an Unknown row
- Generated from a date range in config (2024-01-01 to 2027-12-31, 1,461 days), not loaded from a source.
  It's rebuilt with a full overwrite each run: small, derived, and idempotent.
- `date_key` such as `20261219`: a readable integer key, standard Kimball practice.
- **Unknown row (`date_key = -1`):** facts without a known date (e.g. a PENDING claim has no settlement date)
  point here instead of holding a NULL key, so inner joins to `dim_date` never silently drop them.
- **Found by testing:** Spark's `dayofweek` counts Sunday = 1 (US style). Converted to ISO (Monday = 1).

## D25. Batch 3 is generated by replaying batches 1-2 in memory, not by reading the files back
- `--only-batch 3` rebuilds batches 1 and 2 from the same seed without writing them, then keeps using the
  same random generator for batch 3. Batch 3's IDs (next claim/member/provider numbers, which claims are
  still PENDING) line up with the files already on disk, and batches 1-2 are never rewritten.
- **Alternative:** parse the existing batch 1-2 files to rebuild the state. More code, and the generator
  would depend on its own output format.
- **Why fixed counts (20 movers, 100 settlements, ...) instead of rates:** batch 3 is a small targeted test.
  5 members who already moved in batch 2 move again, so Gold's SCD2 has members with 3 versions.
- **Trade-off:** the batch 1-2 code must not change, or batch 3 would no longer match the files on disk.
  `tests/test_generator.py` checks that batches 1-2 are byte-identical with and without batch 3.
