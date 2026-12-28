"""These tests run inside the network of their suite, started by ``tools/ci/stack.py``. Each machine takes its part of them."""

from __future__ import annotations

import os

import pytest


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    part, parts = int(os.environ["SUITE_SHARD"]), int(os.environ["SUITE_SHARDS"])
    config.hook.pytest_deselected(items=[item for number, item in enumerate(items) if number % parts != part - 1])
    items[:] = [item for number, item in enumerate(items) if number % parts == part - 1]
