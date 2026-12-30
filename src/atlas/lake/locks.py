"""Locks of the light profile: one file per name, held with ``flock``, which the system frees if the process dies."""

from __future__ import annotations

import fcntl
import os
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path

from atlas.core.errors import LeaseLostError, LockedError


class FileLease:
    def __init__(self, name: str, path: Path, descriptor: int) -> None:
        self._name, self._path, self._descriptor = name, path, descriptor

    def check(self) -> None:
        """The lock is on the file that was opened. If its path has another one, or none, somebody else can be the owner."""
        mine = os.fstat(self._descriptor)
        try:
            now = self._path.stat()
        except FileNotFoundError:
            now = None
        if now is None or (now.st_dev, now.st_ino) != (mine.st_dev, mine.st_ino):
            raise LeaseLostError(f"the lock {self._name} is no longer ours")


class FileLocks:
    def __init__(self, folder: Path) -> None:
        self._folder = folder

    @contextmanager
    def hold(self, name: str, *, wait: bool) -> Generator[FileLease]:
        self._folder.mkdir(parents=True, exist_ok=True)
        path = self._folder / f"{name}.lock"
        descriptor = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX if wait else fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise LockedError(f"{name} is already running") from None
            yield FileLease(name, path, descriptor)
        finally:
            os.close(descriptor)
