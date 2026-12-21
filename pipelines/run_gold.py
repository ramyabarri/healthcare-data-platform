"""Build the Gold layer (Phase 3, in progress: dim_date only so far).

Run from the repo root:
    python -m pipelines.run_gold
"""
from src.common.audit import audit_step, new_run_id
from src.common.config import load_config
from src.common.spark import get_spark
from src.gold.dim_date import write_dim_date


def main():
    cfg = load_config()
    spark = get_spark(cfg)
    run_id = new_run_id()
    print(f"run_id = {run_id}")

    with audit_step(spark, cfg, run_id, None, "dim_date", "gold") as step:
        step["rows_out"] = write_dim_date(spark, cfg)
        print(f"[gold] dim_date: {step['rows_out']} rows")


if __name__ == "__main__":
    main()
