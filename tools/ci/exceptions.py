"""Reads the advisories that are accepted for now, and passes the same list to every scanner.

There is a file for each piece in ``security/exceptions``, so a package of work adds the ones of its own image without
touching a workflow. The day after ``expires``, everything that calls this fails until somebody decides again.
"""

from __future__ import annotations

import argparse
import re
import sys
import tomllib
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import cast

FOLDER = Path("security/exceptions")
_ID = re.compile(r"(CVE-\d{4}-\d{4,}|GHSA(-[0-9a-z]{4}){3}|PYSEC-\d{4}-\d+)")
_LONGEST = timedelta(days=366)


@dataclass(frozen=True, slots=True)
class Accepted:
    piece: str
    ids: tuple[str, ...]
    expires: date
    reason: str


def read(folder: Path, today: date) -> list[Accepted]:
    return [item for path in sorted(folder.glob("*.toml")) for item in _file(path, today)]


def _file(path: Path, today: date) -> list[Accepted]:
    try:
        found = tomllib.loads(path.read_text(encoding="utf-8"))
        if found.keys() != {"piece", "accepted"} or not str(found["piece"]).strip():
            raise ValueError("a file has a piece and its list of accepted advisories")
        return [_accepted(found["piece"], item, today) for item in cast("list[dict[str, object]]", found["accepted"])]
    except ValueError as error:
        raise SystemExit(f"{path.name}: {error}") from error


def _accepted(piece: str, item: dict[str, object], today: date) -> Accepted:
    ids, expires, reason = item.get("ids"), item.get("expires"), item.get("reason")
    if extra := item.keys() - {"ids", "expires", "reason"}:
        raise ValueError(f"unknown: {', '.join(sorted(extra))}")
    if not isinstance(ids, list) or not ids:
        raise ValueError("ids is the list of names of the advisory")
    names = tuple(str(name) for name in cast("list[object]", ids))
    if wrong := [name for name in names if not _ID.fullmatch(name)]:
        raise ValueError(f"{wrong[0]} is not the name of an advisory")
    if not isinstance(reason, str) or not reason.strip():
        raise ValueError(f"{names[0]} has no reason")
    if not isinstance(expires, date) or isinstance(expires, datetime):
        raise ValueError(f"{names[0]} needs expires, a day such as 2027-03-28")
    if expires < today:
        raise ValueError(f"{names[0]} expired on {expires}: update the piece, or decide again and write why")
    if expires - today > _LONGEST:
        raise ValueError(f"{names[0]} expires in more than a year")
    return Accepted(piece, names, expires, " ".join(reason.split()))


def for_pip_audit(accepted: Iterable[Accepted]) -> list[str]:
    return [word for item in accepted for name in item.ids for word in ("--ignore-vuln", name)]


def for_trivy(accepted: Iterable[Accepted]) -> str:
    lines = [line for item in accepted for line in (f"# {item.piece}: {item.reason}", *(f"{name} exp:{item.expires}" for name in item.ids))]
    return "".join(f"{line}\n" for line in lines)


def main(arguments: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tool", choices=("pip-audit", "trivy"), help="whose options to print")
    parser.add_argument("--folder", type=Path, default=FOLDER)
    options = parser.parse_args(arguments)
    accepted = read(options.folder, datetime.now(UTC).date())
    if options.tool == "trivy":
        sys.stdout.write(for_trivy(accepted))
    else:
        print(*for_pip_audit(accepted))
    return 0


if __name__ == "__main__":
    sys.exit(main())
