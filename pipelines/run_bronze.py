"""Load one batch of every configured dataset into Bronze.

Run from the repo root:
    python -m pipelines.run_bronze --batch batch_001
    python -m pipelines.run_bronze --batch batch_002 --datasets claims
"""
import argparse

from src.bronze.ingest import ingest
from src.common.audit import new_run_id
from src.common.config import load_config, load_datasets
from src.common.spark import get_spark


def main():
    datasets = load_datasets()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--batch", required=True, help="landing subfolder, e.g. batch_001")
    parser.add_argument("--datasets", nargs="+", default=list(datasets), choices=list(datasets))
    args = parser.parse_args()

    cfg = load_config()
    spark = get_spark(cfg)
    run_id = new_run_id()
    print(f"run_id = {run_id}")
    for name in args.datasets:
        ingest(spark, cfg, datasets, name, args.batch, run_id)


if __name__ == "__main__":
    main()
