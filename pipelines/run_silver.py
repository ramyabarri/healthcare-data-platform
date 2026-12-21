"""Process every Bronze batch not yet in Silver, for every configured dataset.

Run from the repo root, after pipelines.run_bronze:
    python -m pipelines.run_silver

No --batch argument: the watermark in control/watermarks decides what's new.
"""
import argparse

from src.common.audit import new_run_id
from src.common.config import load_config, load_datasets
from src.common.spark import get_spark
from src.silver.process import run_incremental


def main():
    datasets = load_datasets()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--datasets", nargs="+", default=list(datasets), choices=list(datasets))
    args = parser.parse_args()

    cfg = load_config()
    spark = get_spark(cfg)
    run_id = new_run_id()
    print(f"run_id = {run_id}")
    for name in args.datasets:
        run_incremental(spark, cfg, datasets, name, run_id)


if __name__ == "__main__":
    main()
