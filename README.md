# Healthcare Claims Data Platform

A medallion (Bronze / Silver / Gold) pipeline for healthcare claims, built with PySpark and Delta Lake on Databricks. It ingests member, provider and claims data, enforces data quality, handles late-arriving updates idempotently, and publishes a star schema with SCD Type 2 dimensions. All data is synthetic.

## Architecture

```mermaid
flowchart LR
    A[Source files] --> B[Bronze<br/>raw, append-only]
    B --> DQ{Data quality<br/>checks}
    DQ -->|pass| C[Silver<br/>cleaned, typed,<br/>deduplicated]
    DQ -->|fail| Q[Quarantine]
    C --> D[Gold<br/>star schema]
```

- **Bronze:** raw data with ingestion metadata. Already-loaded batches are skipped.
- **Silver:** cleaned, validated and typed. Failed rows go to quarantine with their failure reasons. Valid rows are deduplicated and merged by business key, with Change Data Feed enabled.
- **Gold:** `fact_claims`, `dim_member` (SCD2), `dim_provider` (SCD2) and `dim_date`.

## Key Features

- **Idempotent loads:** re-running a batch creates no duplicates.
- **Late-arriving updates:** claims move from PENDING to PAID or DENIED. The MERGE only applies newer records, so stale resends are ignored.
- **Data quality:** required fields, referential integrity, valid amounts and statuses. No row is silently dropped.
- **SCD Type 2:** member and provider history built from the Change Data Feed, with point-in-time joins in `fact_claims`.
- **Reconciliation:** Silver vs Gold row counts, billed totals and missing dimension keys are checked; any mismatch fails the job.
- **Orchestration:** a Databricks Job runs Bronze, Silver and Gold in sequence.

## Results

The test data has defects planted in known quantities (invalid claims, duplicates, late status updates, stale resends, address and specialty changes), recorded in a manifest so the output can be checked against it.

| Table | Rows |
|---|---|
| Silver claims | 6,000 (45 quarantined, all matching the manifest) |
| Silver members / providers | 1,100 / 110 |
| `dim_member` | 1,150 (1,100 current) |
| `dim_provider` | 115 (110 current) |
| `fact_claims` | 6,000 |

## Repository Structure

```
databricks/       Databricks notebooks (Bronze, Silver, Gold)
config/           Dataset schemas, keys and DQ rules
data_generator/   Synthetic data generator
src/              Local PySpark implementation
pipelines/        Local entry points
scripts/          Checks against the manifest, table viewer
tests/            pytest suite
docs/             Design decisions and results
```

The local version (`src/`) covers Bronze and Silver with config-driven DQ rules, a watermark for incremental loads, a run log and 32 tests. The full Gold layer is in the Databricks notebooks.

## Running Locally

Requires Python 3.11 and Java 17 (Spark 4 needs Java 17 or 21). Setup on macOS with Homebrew and conda:

```bash
brew install openjdk@17
conda create -n hdp python=3.11 -y
conda activate hdp
# Set JAVA_HOME for this env only, so other projects keep their own Java
conda env config vars set JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
conda activate hdp            # re-activate to pick up JAVA_HOME
pip install -r requirements.txt
python -m scripts.smoke_test  # ends with SMOKE TEST PASSED
```

Then run the pipeline:

```bash
python -m data_generator.generate
python -m pipelines.run_bronze --batch batch_001
python -m pipelines.run_bronze --batch batch_002
python -m pipelines.run_silver
python -m scripts.check_silver        # ends with SILVER CHECK PASSED
python -m pytest -q
```

Optional third batch (more address changes, settlements and defects; batches 1 and 2 stay unchanged):

```bash
python -m data_generator.generate --only-batch 3
python -m pipelines.run_bronze --batch batch_003
python -m pipelines.run_silver
python -m scripts.check_quarantine --batch batch_003   # ends with QUARANTINE CHECK PASSED
python -m scripts.check_silver                         # adds the batch-3 checks
```

## Design Decisions

Every design choice, the alternatives considered and the trade-offs are in [docs/design_decisions.md](docs/design_decisions.md). Measured numbers are in [docs/results.md](docs/results.md).

## Known Limitations

- SCD2 dimensions are rebuilt from the full Change Data Feed on each run, so history depends on change-data retention (VACUUM). Next step: merge only new changes into the dimensions.
- The Databricks notebooks re-implement the logic instead of calling `src/`.
- Databricks Silver reprocesses all of Bronze on each run (MERGE keeps it idempotent); the local version uses a watermark.

## Roadmap

- Databricks notebooks call the shared `src/` package (one implementation)
- Incremental (watermark) reads in Databricks Silver
- Policies and payments datasets
- Performance benchmarks at 10K, 100K and 1M rows
- Power BI dashboard on Gold
- Azure deployment: ADLS Gen2, Key Vault, Data Factory

## Tech Stack

Databricks, PySpark, Delta Lake, Unity Catalog, Change Data Feed, Python, pytest
