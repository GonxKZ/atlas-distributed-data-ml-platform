"""Turns the report that coverage.py has just written into a table with one row for each module of Atlas."""

from __future__ import annotations

import argparse
import sys
from collections import Counter
from collections.abc import Sequence
from pathlib import Path
from xml.etree import ElementTree  # nosec B405


def main(arguments: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    lines, covered = Counter[str](), Counter[str]()
    for found in ElementTree.parse(parser.parse_args(arguments).report).getroot().iter("class"):  # nosec B314
        module = Path(found.get("filename", "")).parts[0].removesuffix(".py")
        for line in found.iter("line"):
            for name in (module, "**all**"):
                lines[name] += 1
                covered[name] += line.get("hits") != "0"
    print("| Module | Lines | Covered |\n|---|---:|---:|")
    for name in [*sorted(lines.keys() - {"**all**"}), "**all**"]:
        print(f"| {name} | {lines[name]} | {100 * covered[name] / lines[name]:.0f} % |")
    return 0


if __name__ == "__main__":
    sys.exit(main())
