"""Turns the JSON report of coverage.py into a table with one row for each module of Atlas."""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from collections.abc import Sequence
from pathlib import Path


def main(arguments: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    lines, covered = Counter[str](), Counter[str]()
    for path, found in json.loads(parser.parse_args(arguments).report.read_text(encoding="utf-8"))["files"].items():
        parts = Path(path).parts
        module = parts[parts.index("atlas") + 1].removesuffix(".py")
        for name in (module, "**all**"):
            lines[name] += found["summary"]["num_statements"]
            covered[name] += found["summary"]["covered_lines"]
    print("| Module | Lines | Covered |\n|---|---:|---:|")
    for name in [*sorted(lines.keys() - {"**all**"}), "**all**"]:
        if lines[name]:
            print(f"| {name} | {lines[name]} | {100 * covered[name] / lines[name]:.0f} % |")
    return 0


if __name__ == "__main__":
    sys.exit(main())
