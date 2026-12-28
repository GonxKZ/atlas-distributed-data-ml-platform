"""One owner per name, also between processes, and an owner that finds out when it is no longer one."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

from atlas.core.errors import LeaseLostError, LockedError
from atlas.lake.locks import FileLocks

HOLD = """
import sys
from pathlib import Path
from atlas.lake.locks import FileLocks
with FileLocks(Path(sys.argv[1])).hold("publisher", wait=False):
    print("mine", flush=True)
    sys.stdin.readline()
"""


def test_a_second_owner_is_refused_until_the_first_one_leaves(tmp_path: Path) -> None:
    locks = FileLocks(tmp_path)
    with locks.hold("publisher", wait=False) as lease:
        lease.check()
        with pytest.raises(LockedError, match="publisher"), locks.hold("publisher", wait=False):
            pass
        with locks.hold("another", wait=False):
            pass
    with locks.hold("publisher", wait=True):
        pass


def test_the_lock_holds_between_processes(tmp_path: Path) -> None:
    other = subprocess.Popen([sys.executable, "-c", HOLD, str(tmp_path)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    assert other.stdin is not None
    assert other.stdout is not None
    try:
        assert other.stdout.readline() == "mine\n"
        with pytest.raises(LockedError), FileLocks(tmp_path).hold("publisher", wait=False):
            pass
    finally:
        other.communicate("leave\n", timeout=60)
    with FileLocks(tmp_path).hold("publisher", wait=False):
        pass


def test_an_owner_whose_lock_was_deleted_must_stop(tmp_path: Path) -> None:
    with FileLocks(tmp_path).hold("publisher", wait=False) as lease:
        for file in tmp_path.iterdir():
            file.unlink()
        with pytest.raises(LeaseLostError, match="publisher"):
            lease.check()
