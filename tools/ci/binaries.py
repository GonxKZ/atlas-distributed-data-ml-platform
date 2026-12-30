"""Downloads the programs of ``binaries.toml`` and installs them only if they are the expected files."""

from __future__ import annotations

import argparse
import hashlib
import io
import sys
import tarfile
import tomllib
from collections.abc import Iterable, Sequence
from pathlib import Path
from urllib.request import urlopen

TABLE = Path(__file__).with_suffix(".toml")


def install(names: Iterable[str], table: Path, folder: Path) -> None:
    known = tomllib.loads(table.read_text(encoding="utf-8"))
    for name in names:
        if name not in known:
            raise SystemExit(f"{name} is not in {table.name}")
        # The addresses are in the repository, and the digest is checked before anything uses the file.
        with urlopen(known[name]["url"], timeout=120) as answer:  # nosec B310  # nosemgrep: dynamic-urllib-use-detected
            content = answer.read()
        if (found := hashlib.sha256(content).hexdigest()) != known[name]["sha256"]:
            raise SystemExit(f"{name}: the file that arrived has another digest, {found}")
        if member := known[name].get("member"):
            with tarfile.open(fileobj=io.BytesIO(content)) as archive:
                inside = archive.extractfile(member)
                if inside is None:
                    raise SystemExit(f"{name}: {member} is not a file")
                content = inside.read()
        folder.mkdir(parents=True, exist_ok=True)
        (folder / name).write_bytes(content)
        (folder / name).chmod(0o755)


def main(arguments: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("names", nargs="+")
    parser.add_argument("--to", type=Path, required=True, metavar="FOLDER")
    options = parser.parse_args(arguments)
    install(options.names, TABLE, options.to)
    return 0


if __name__ == "__main__":
    sys.exit(main())
