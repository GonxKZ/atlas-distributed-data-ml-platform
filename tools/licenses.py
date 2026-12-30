"""Lists the license of every installed package, and fails if one cannot go with a project under the MIT license."""

from __future__ import annotations

import argparse
import csv
import re
import sys
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from importlib.metadata import PackageMetadata, distributions
from pathlib import Path

_OURS = "atlas-platform"
_FINE = frozenset(
    [
        "0BSD",
        "Apache-2.0",
        "Artistic-1.0",
        "Artistic-2.0",
        "BSD-2-Clause",
        "BSD-3-Clause",
        "CC0-1.0",
        "ISC",
        "MIT",
        "MIT-0",
        "MIT-CMU",
        "PSF-2.0",
        "Python-2.0",
        "Unlicense",
        "Zlib",
        "MPL-2.0",
        "LGPL-2.1-only",
        "LGPL-2.1-or-later",
        "LGPL-3.0-only",
        "LGPL-3.0-or-later",
    ]
)
"""The last row asks to publish the changes to those libraries. Atlas imports them as they are."""
_CLASSIFIERS = {
    "Apache Software License": "Apache-2.0",
    "Artistic License": "Artistic-1.0",
    "BSD License": "BSD-3-Clause",
    "GNU General Public License (GPL)": "GPL-1.0-or-later",
    "GNU General Public License v2 or later (GPLv2+)": "GPL-2.0-or-later",
    "GNU Library or Lesser General Public License (LGPL)": "LGPL-2.1-or-later",
    "ISC License (ISCL)": "ISC",
    "MIT License": "MIT",
    "Mozilla Public License 2.0 (MPL 2.0)": "MPL-2.0",
    "Python Software Foundation License": "PSF-2.0",
}
_WRITTEN_OUT = {"BSD": "BSD-3-Clause", "3-Clause BSD License": "BSD-3-Clause", "Apache License, Version 2.0": "Apache-2.0"}
_READ_BY_HAND = {"skops": "MIT"}
"""Packages whose metadata say nothing useful. Read in the license file that they install."""


@dataclass(frozen=True, slots=True)
class Package:
    name: str
    version: str
    license: str


def compatible(expression: str) -> bool:
    """Evaluate an SPDX expression: every part of an ``AND`` has to be fine, and one of an ``OR``. Text that is not one is not fine."""
    words = re.findall(r"[()]|[^\s()]+", expression)

    def either() -> bool:
        fine = both()
        while words and words[0] == "OR":
            words.pop(0)
            fine = both() or fine
        return fine

    def both() -> bool:
        fine = one()
        while words and words[0] == "AND":
            words.pop(0)
            fine = one() and fine
        return fine

    def one() -> bool:
        word = words.pop(0)
        fine = either() if word == "(" else word in _FINE
        if word == "(" and words.pop(0) != ")":
            return False
        if words and words[0] == "WITH":
            del words[:2]
        return fine

    try:
        return either() and not words
    except IndexError:  # it ends before it says everything
        return False


def declared(metadata: PackageMetadata) -> str:
    """What a package says of itself: an SPDX expression, its classifiers, or the first line of the old free text."""
    if metadata["Name"].lower() in _READ_BY_HAND:
        return _READ_BY_HAND[metadata["Name"].lower()]
    if expression := metadata.get("License-Expression"):
        return expression
    names = [value.rsplit(" :: ", 1)[-1] for value in metadata.get_all("Classifier") or () if value.startswith("License ::")]
    if names:
        return " OR ".join(_CLASSIFIERS.get(name, "LicenseRef-" + re.sub(r"\W+", "-", name)) for name in names)
    first = next(iter((metadata.get("License") or "").strip().splitlines()), "")
    return _WRITTEN_OUT.get(first, first)


def installed() -> list[Package]:
    found = {item.metadata["Name"].lower(): Package(item.metadata["Name"], item.version, declared(item.metadata)) for item in distributions()}
    return [found[name] for name in sorted(found) if name != _OURS]


def report(packages: Iterable[Package], out: Path | None) -> int:
    rows = list(packages)
    if out is not None:
        out.parent.mkdir(parents=True, exist_ok=True)
        with out.open("w", encoding="utf-8", newline="") as file:
            csv.writer(file, lineterminator="\n").writerows([("package", "version", "license"), *((p.name, p.version, p.license) for p in rows)])
    wrong = [package for package in rows if not compatible(package.license)]
    for package in wrong:
        print(f"{package.name} {package.version} declares {package.license or 'no license'}, which cannot go with MIT", file=sys.stderr)
    return 1 if wrong else 0


def main(arguments: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, help="write the list to this CSV file")
    return report(installed(), parser.parse_args(arguments).out)


if __name__ == "__main__":
    sys.exit(main())
