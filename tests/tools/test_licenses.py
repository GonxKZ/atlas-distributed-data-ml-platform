"""Whatever is installed can go with a project under the MIT license."""

from __future__ import annotations

import csv
from pathlib import Path

import pytest

from tools import licenses


@pytest.mark.parametrize(
    ("declared", "verdict"),
    [
        ("MIT", True),
        ("Apache-2.0 OR BSD-3-Clause", True),
        ("MPL-2.0", True),
        ("LGPL-3.0-only", True),
        ("GPL-3.0-or-later", False),
        ("MIT OR GPL-3.0-only", True),
        ("MIT AND GPL-3.0-only", False),
        ("(MIT OR GPL-2.0-only) AND Apache-2.0", True),
        ("Apache-2.0 WITH LLVM-exception", True),
        ("AGPL-3.0-only", False),
        ("SSPL-1.0", False),
        ("LicenseRef-Proprietary", False),
        ("", False),
        ("MIT and GPL-3.0-only", False),
        ("MIT GPL-3.0-only", False),
        ("Apache-2.0 / GPL-2.0-only", False),
        ("(MIT) GPL-3.0-only", False),
        ("MIT OR", False),
        ("(MIT", False),
    ],
)
def test_what_can_go_with_mit(declared: str, verdict: bool) -> None:
    assert licenses.compatible(declared) is verdict


def test_every_installed_package_has_a_license_that_can_go_with_mit(tmp_path: Path) -> None:
    out = tmp_path / "licenses.csv"
    assert licenses.main(["--out", str(out)]) == 0
    with out.open(encoding="utf-8", newline="") as file:
        rows = {row["package"]: row for row in csv.DictReader(file)}
    assert len(rows) > 100
    assert rows["psycopg"]["license"] == "LGPL-3.0-only"
    assert "atlas-platform" not in rows


def test_a_package_without_a_known_license_is_named(capsys: pytest.CaptureFixture[str]) -> None:
    found = [licenses.Package("strange", "1.0", "LicenseRef-Proprietary"), licenses.Package("fine", "1.0", "MIT")]
    assert licenses.report(found, None) == 1
    printed = capsys.readouterr().err
    assert "strange 1.0" in printed
    assert "fine" not in printed
