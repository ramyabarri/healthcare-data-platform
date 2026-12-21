"""Shared pytest fixtures.

Starting Spark takes several seconds, so one session is shared by all tests
(scope="session"). Each test gets its own config whose paths point at a fresh
temp folder, so tests never touch data/ and never see each other's tables.
"""
import pytest

from src.common.config import load_config
from src.common.spark import get_spark


@pytest.fixture(scope="session")
def spark():
    session = get_spark(load_config("local"))
    yield session
    session.stop()


@pytest.fixture
def cfg(tmp_path):
    c = load_config("local")
    for layer in c["paths"]:
        c["paths"][layer] = str(tmp_path / layer)
    return c
