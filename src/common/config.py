
import os
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIG_DIR = REPO_ROOT / "config"

REQUIRED_DATASET_KEYS = {"source", "primary_key", "version_column", "schema", "dq_rules"}


def load_config(env: str | None = None) -> dict:
    env = env or os.environ.get("HDP_ENV", "local")
    with open(CONFIG_DIR / f"{env}.yaml") as f:
        cfg = yaml.safe_load(f)
    for name, path in cfg.get("paths", {}).items():
        if "://" not in path and not path.startswith("/"):
            cfg["paths"][name] = str(REPO_ROOT / path)
    return cfg


def load_datasets(path: Path = CONFIG_DIR / "datasets.yaml") -> dict:
    with open(path) as f:
        datasets = yaml.safe_load(f)

    for name, ds in datasets.items():
        missing = REQUIRED_DATASET_KEYS - ds.keys()
        if missing:
            raise ValueError(f"datasets.yaml: '{name}' is missing {sorted(missing)}")

        # Every column a key or rule mentions must exist in the schema.
        columns = set(ds["schema"])
        mentioned = set(ds["primary_key"]) | {ds["version_column"]}
        mentioned |= set(ds.get("clean", {}).get("uppercase", []))
        for rule in ds["dq_rules"]:
            mentioned |= set(rule.get("columns", [])) | {rule.get("column")} - {None}
        unknown = mentioned - columns
        if unknown:
            raise ValueError(f"datasets.yaml: '{name}' mentions columns not in its schema: {sorted(unknown)}")
    return datasets


def table_path(cfg: dict, layer: str, table: str) -> str:
    return f"{cfg['paths'][layer]}/{table}"
