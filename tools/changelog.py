"""Puts the lines that each package of work left in ``changes/`` into ``CHANGELOG.md``, and reads the notes of a version."""

from __future__ import annotations

import argparse
import re
import sys
from collections.abc import Sequence
from datetime import UTC, date, datetime
from pathlib import Path

_KINDS = ("Added", "Changed", "Deprecated", "Removed", "Fixed", "Security")
"""Those of https://keepachangelog.com/en/1.1.0/."""

type Lines = dict[str, list[str]]


def _read(name: str, text: str) -> Lines:
    """The items under each heading. Whatever would be lost on the way is an error."""
    found: Lines = {}
    kind = ""
    for line in text.splitlines():
        if line.startswith("### "):
            kind = line.removeprefix("### ").strip()
            if kind not in _KINDS:
                raise SystemExit(f"{name}: {kind} is not one of {', '.join(_KINDS)}")
            found.setdefault(kind, [])
        elif line.startswith("- ") and kind:
            found[kind].append(line)
        elif line.startswith("  ") and kind and found[kind]:
            found[kind][-1] += f"\n{line}"
        elif line.strip():
            raise SystemExit(f"{name}: this line is not under a kind of change: {line}")
    if not found or not all(found.values()):
        raise SystemExit(f"{name}: there is a heading without lines")
    return found


def _write(lines: Lines) -> str:
    return "\n".join(f"### {kind}\n\n" + "".join(f"{item}\n" for item in lines[kind]) for kind in _KINDS if lines.get(kind))


def _sections(text: str) -> tuple[str, dict[str, str]]:
    """What comes before the first version, and the text of each heading ``## [name]``."""
    head, *parts = re.split(r"^(?=## \[)", text, flags=re.MULTILINE)
    return head, {part.split("\n", 1)[0]: part.split("\n", 1)[1].strip("\n") for part in parts}


def _save(path: Path, head: str, sections: dict[str, str]) -> None:
    path.write_text(head + "\n".join(f"{title}\n" + (f"\n{body}\n" if body else "") for title, body in sections.items()), encoding="utf-8")


def join(root: Path) -> None:
    files = sorted((root / "changes").glob("*.md"))
    head, sections = _sections((root / "CHANGELOG.md").read_text(encoding="utf-8"))
    current = sections.get("## [Unreleased]", "")
    joined = _read("CHANGELOG.md", current) if current.startswith("### ") else {}
    for path in files:
        for kind, items in _read(path.name, path.read_text(encoding="utf-8")).items():
            joined.setdefault(kind, []).extend(items)
    sections["## [Unreleased]"] = _write(joined).strip("\n")
    _save(root / "CHANGELOG.md", head, sections)
    for path in files:
        path.unlink()


def release(root: Path, version: str, day: date) -> None:
    join(root)
    head, sections = _sections((root / "CHANGELOG.md").read_text(encoding="utf-8"))
    lines = sections.pop("## [Unreleased]")
    _save(root / "CHANGELOG.md", head, {"## [Unreleased]": "", f"## [{version}] - {day}": lines, **sections})


def notes(root: Path, version: str) -> str:
    _, sections = _sections((root / "CHANGELOG.md").read_text(encoding="utf-8"))
    for title, body in sections.items():
        if title.startswith(f"## [{version}] "):
            return f"{body}\n"
    raise SystemExit(f"CHANGELOG.md has no section for {version}")


def main(arguments: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    orders = parser.add_subparsers(dest="order", required=True)
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--root", type=Path, default=Path.cwd())
    orders.add_parser("join", parents=[common], help="move changes/*.md to Unreleased")
    new = orders.add_parser("release", parents=[common], help="join, and give Unreleased a version")
    new.add_argument("version")
    new.add_argument("--date", type=date.fromisoformat, default=datetime.now(UTC).date())
    orders.add_parser("notes", parents=[common], help="print the lines of a version").add_argument("version")
    options = parser.parse_args(arguments)
    if options.order == "join":
        join(options.root)
    elif options.order == "release":
        release(options.root, options.version, options.date)
    else:
        sys.stdout.write(notes(options.root, options.version))
    return 0


if __name__ == "__main__":
    sys.exit(main())
