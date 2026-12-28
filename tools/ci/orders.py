"""Runs the orders of the documents as they are written, one block after another, and says how long each one took.

Whoever reads the README copies its orders, so CI copies them too. A block of orders has the mark ``bash``. The clone and
the ``cd`` into it are left out, because CI already has its own.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
import time
from collections.abc import Sequence
from pathlib import Path

_BLOCK = re.compile(r"^```(\w+)\n(.*?)^```$", re.MULTILINE | re.DOTALL)
_ALREADY_DONE = re.compile(r"^(git clone|cd) .*\n", re.MULTILINE)
_NOT_RUN = {"sh", "shell", "console", "zsh"}


def blocks(document: Path) -> list[str]:
    text, found = document.read_text(encoding="utf-8"), list[str]()
    for block in _BLOCK.finditer(text):
        mark, orders = block.groups()
        if mark in _NOT_RUN:
            line = text.count("\n", 0, block.start()) + 1
            raise SystemExit(f"{document}:{line}: mark the orders as bash, because nobody runs the ones of {mark}")
        if mark == "bash" and (left := _ALREADY_DONE.sub("", orders).strip()):
            found.append(left)
    if not found:
        raise SystemExit(f"{document} has no orders")
    return found


def main(arguments: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("documents", nargs="+", type=Path)
    for order in [order for document in parser.parse_args(arguments).documents for order in blocks(document)]:
        print(f"$ {order}", flush=True)
        begun = time.monotonic()
        code = subprocess.run(["bash", "-euo", "pipefail", "-c", order], check=False).returncode
        print(f"# {time.monotonic() - begun:.0f} s", flush=True)
        if code:
            return code
    return 0


if __name__ == "__main__":
    sys.exit(main())
