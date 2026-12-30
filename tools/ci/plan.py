"""Decides what CI has to run: the suites of ``tests/stack`` that a change touches, and Java once it exists.

It prints ``name=value`` lines for ``GITHUB_OUTPUT``. Only the standard library, so it runs with the Python of the runner.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import tomllib
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, fields
from fnmatch import fnmatchcase
from pathlib import Path
from typing import cast

EVENTS = ("pull_request", "nightly")
_EVERY_SUITE = ("tools/ci/stack.py", "tests/stack/conftest.py", ".github/workflows/integration.yml")
"""Whoever changes how a suite runs finds out about all of them."""


@dataclass(frozen=True, slots=True)
class Suite:
    name: str
    title: str
    when: tuple[str, ...]
    paths: tuple[str, ...]
    """Patterns of ``fnmatch``, where ``*`` also crosses folders."""
    timeout_minutes: int
    shards: int = 1


def read(folder: Path) -> Suite:
    """One ``suite.toml``. Whatever is wrong in it stops the run: a suite that is skipped in silence protects nobody."""
    path = folder / "suite.toml"
    try:
        found = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError) as error:
        raise SystemExit(f"{path}: {error}") from error
    known = {field.name for field in fields(Suite)} - {"name"}
    if wrong := (known - {"shards"} - found.keys()) | (found.keys() - known):
        raise SystemExit(f"{path}: missing or unknown: {', '.join(sorted(wrong))}")
    for name in ("when", "paths"):
        if not found[name] or not all(isinstance(value, str) for value in cast("list[object]", found[name])):
            raise SystemExit(f"{path}: {name} is a list of texts")
    if unknown := set(found["when"]) - set(EVENTS):
        raise SystemExit(f"{path}: {', '.join(sorted(unknown))} is not one of {', '.join(EVENTS)}")
    for name in ("timeout_minutes", "shards"):
        if not isinstance(value := found.get(name, 1), int) or value < 1:
            raise SystemExit(f"{path}: {name} is a number from 1")
    if not (folder / "compose.yaml").is_file():
        raise SystemExit(f"{folder.name} has no compose.yaml")
    return Suite(folder.name, found["title"], tuple(found["when"]), tuple(found["paths"]), found["timeout_minutes"], found.get("shards", 1))


def suites(root: Path) -> list[Suite]:
    return [read(path.parent) for path in sorted(root.glob("tests/stack/*/suite.toml"))]


def matrix(found: Iterable[Suite], event: str, changed: Sequence[str] | None) -> list[dict[str, str | int]]:
    """One job for each part of each suite. Without a list of changes, whatever the event allows."""

    def touched(suite: Suite) -> bool:
        patterns = (*suite.paths, f"tests/stack/{suite.name}/*", *_EVERY_SUITE)
        return changed is None or any(fnmatchcase(path, pattern) for path in changed for pattern in patterns)

    return [
        {"name": suite.name, "shard": shard, "shards": suite.shards, "timeout_minutes": suite.timeout_minutes}
        for suite in found
        if event in suite.when and touched(suite)
        for shard in range(1, suite.shards + 1)
    ]


def changes(root: Path, base: str) -> list[str] | None:
    """Files that differ from the point where the branch left ``base``. ``None`` if Git does not know that commit."""
    if not base.strip("0"):
        return None
    done = subprocess.run(["git", "diff", "--name-only", f"{base}...HEAD"], cwd=root, capture_output=True, text=True, check=False)
    return done.stdout.splitlines() if done.returncode == 0 else None


def main(arguments: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--event", choices=EVENTS, required=True)
    parser.add_argument("--base", default="", help="commit to compare with; without it, everything the event allows")
    parser.add_argument("--root", type=Path, default=Path.cwd())
    options = parser.parse_args(arguments)
    jobs = matrix(suites(options.root), options.event, changes(options.root, options.base))
    print(f"suites={json.dumps(jobs, separators=(',', ':'))}")
    print(f"java={str((options.root / 'stream-job' / 'pom.xml').is_file()).lower()}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
