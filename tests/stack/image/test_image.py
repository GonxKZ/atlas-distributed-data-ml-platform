"""What three containers of the image left behind. None of them had network, privileges or a place to write besides its own."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

DATA = Path("/data")


@pytest.fixture(scope="module")
def identity() -> dict[str, Any]:
    return json.loads((DATA / "identity.json").read_text(encoding="utf-8"))


def test_it_is_nobody_in_particular(identity: dict[str, Any]) -> None:
    assert identity["uid"] == 10001
    assert identity["capabilities"] == 0


def test_it_had_no_network(identity: dict[str, Any]) -> None:
    assert identity["networks"] == ["lo"]


def test_it_only_writes_in_its_folder(identity: dict[str, Any]) -> None:
    assert identity["writable"] == ["/data", "/tmp"]


def test_it_knows_of_which_commit_it_is(identity: dict[str, Any]) -> None:
    assert identity["commit"]


def test_its_configuration_is_right() -> None:
    assert "the configuration is right" in (DATA / "check.txt").read_text(encoding="utf-8")


def test_the_whole_platform_ran_inside() -> None:
    summary = json.loads((DATA / "demo.json").read_text(encoding="utf-8"))
    assert summary["differences"] == 0
    assert summary["compared"] > 0
    assert summary["answers"] > 0
    assert summary["in_service"][-1][1] == 1, "it ends with the rate of the courier in service"
    assert (DATA / "demo" / "lake" / "catalog.db").is_file()
