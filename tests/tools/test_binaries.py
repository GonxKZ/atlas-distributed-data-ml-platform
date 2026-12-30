"""A tool that CI downloads runs only if it is the file whose digest is in the repository."""

from __future__ import annotations

import hashlib
import io
import os
import subprocess
import tarfile
from pathlib import Path

import pytest

from tools.ci import binaries

SCRIPT = b"#!/bin/sh\necho it runs\n"


@pytest.fixture
def table(tmp_path: Path) -> Path:
    archive = tmp_path / "tool.tar.gz"
    with tarfile.open(archive, "w:gz") as tar:
        for name in ("tool-1.0/tool", "../outside"):
            member = tarfile.TarInfo(name)
            member.size = len(SCRIPT)
            tar.addfile(member, io.BytesIO(SCRIPT))
    (tmp_path / "plain").write_bytes(SCRIPT)
    path = tmp_path / "binaries.toml"
    path.write_text(
        f'[tool]\nurl = "{archive.as_uri()}"\nsha256 = "{hashlib.sha256(archive.read_bytes()).hexdigest()}"\nmember = "tool-1.0/tool"\n'
        f'[plain]\nurl = "{(tmp_path / "plain").as_uri()}"\nsha256 = "{hashlib.sha256(SCRIPT).hexdigest()}"\n'
        f'[other]\nurl = "{(tmp_path / "plain").as_uri()}"\nsha256 = "{"0" * 64}"\n',
        encoding="utf-8",
    )
    return path


@pytest.mark.parametrize("name", ["tool", "plain"])
def test_the_right_file_is_installed_and_runs(table: Path, tmp_path: Path, name: str) -> None:
    binaries.install([name], table, tmp_path / "bin")
    assert os.listdir(tmp_path / "bin") == [name], "nothing else comes out of the archive"
    assert subprocess.run([tmp_path / "bin" / name], capture_output=True, check=True).stdout == b"it runs\n"


def test_another_file_is_not_installed(table: Path, tmp_path: Path) -> None:
    with pytest.raises(SystemExit, match=r"other.*digest"):
        binaries.install(["other"], table, tmp_path / "bin")
    assert not (tmp_path / "bin" / "other").exists()
    with pytest.raises(SystemExit, match="unheard"):
        binaries.install(["unheard"], table, tmp_path / "bin")
