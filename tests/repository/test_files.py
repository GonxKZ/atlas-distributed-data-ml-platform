"""What Git follows: nothing large, and nothing about the computer of whoever wrote it."""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
LARGEST = 1 << 20
SOMEBODY = re.compile(rb"(/home/|/Users/|[A-Z]:\\+Users\\+)(?!(runner|atlas|user|you)\b)[A-Za-z0-9._-]+")


@pytest.fixture(scope="module")
def followed() -> list[Path]:
    names = subprocess.run(["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"], cwd=ROOT, capture_output=True, check=True).stdout
    return [ROOT / name.decode() for name in names.split(b"\0") if name and (ROOT / name.decode()).is_file()]


def test_no_file_is_larger_than_one_mebibyte(followed: list[Path]) -> None:
    assert len(followed) > 50
    assert [str(path.relative_to(ROOT)) for path in followed if path.stat().st_size > LARGEST] == []


def test_no_file_has_the_folder_of_a_person(followed: list[Path]) -> None:
    assert SOMEBODY.search(b"/home/" + b"maria/atlas"), "the pattern finds what it looks for"
    assert [str(path.relative_to(ROOT)) for path in followed if SOMEBODY.search(path.read_bytes())] == []
