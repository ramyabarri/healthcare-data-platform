import pytest
import yaml

from src.common.config import load_datasets, table_path


def test_datasets_yaml_is_valid():
    datasets = load_datasets()
    assert {"claims", "members", "providers"} <= datasets.keys()
    assert datasets["claims"]["primary_key"] == ["claim_id"]


def test_references_point_at_known_datasets():
    datasets = load_datasets()
    for name, ds in datasets.items():
        for rule in ds["dq_rules"]:
            if rule["rule"] == "references":
                assert rule["dataset"] in datasets, f"{name} references unknown dataset"
                assert rule["ref_column"] in datasets[rule["dataset"]]["schema"]


def test_rule_on_unknown_column_fails_fast(tmp_path):
    bad = {"claims": {"source": {}, "primary_key": ["claim_id"], "version_column": "ts",
                      "schema": {"claim_id": "string", "ts": "timestamp"},
                      "dq_rules": [{"rule": "not_null", "columns": ["memberid"]}]}}  # typo
    path = tmp_path / "datasets.yaml"
    path.write_text(yaml.safe_dump(bad))
    with pytest.raises(ValueError, match="memberid"):
        load_datasets(path)


def test_missing_key_fails_fast(tmp_path):
    path = tmp_path / "datasets.yaml"
    path.write_text(yaml.safe_dump({"claims": {"source": {}, "schema": {}}}))
    with pytest.raises(ValueError, match="missing"):
        load_datasets(path)


def test_table_path(cfg):
    assert table_path(cfg, "bronze", "claims").endswith("/bronze/claims")
