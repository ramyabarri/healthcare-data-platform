"""Print a Delta table, e.g. to check what a pipeline step wrote.

Run from the repo root:
    python -m scripts.show_table control run_log
    python -m scripts.show_table bronze claims --rows 5
"""
import argparse

from src.common.config import load_config, table_path
from src.common.spark import get_spark

parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
parser.add_argument("layer", help="bronze, silver, gold or control")
parser.add_argument("table")
parser.add_argument("--rows", type=int, default=20)
args = parser.parse_args()

cfg = load_config()
spark = get_spark(cfg)
df = spark.read.format("delta").load(table_path(cfg, args.layer, args.table))
print(f"{df.count()} rows")
df.show(args.rows, truncate=False)
