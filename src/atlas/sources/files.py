"""Files that the company leaves in a folder. Whatever arrives there comes from outside, and may not be what it says it is."""

from __future__ import annotations

import csv
import hashlib
import io
import os
import re
import stat
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from itertools import takewhile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from atlas.core.clock import Micros
from atlas.core.errors import ConfigurationError, RefusedError
from atlas.core.ports import Piece, Repeats
from atlas.core.settings import Paths
from atlas.sources.settings import SourceSettings

_DECIMAL_COMMA = re.compile(r"-?\d+,\d+")

type Rows = Iterator[Mapping[str, object]]


@dataclass(frozen=True, slots=True)
class Files:
    """Every file is a piece, called by its name and its digest.

    The mark is a digest of all the files up to one, in the order of their names. If one of them changes, or a file with
    an earlier name arrives late, no mark matches any more: all of them are offered again, and the lake recognises by
    their digest those that it already has.
    """

    name: str
    version: str
    contract: str
    folder: str
    rows: Callable[[bytes], Rows]
    """What to do with the content of a file."""
    repeats: Repeats = Repeats.SAME

    def pieces(self, paths: Paths, mark: str | None, now: Micros) -> Iterator[Piece]:
        folder = paths.feed / self.folder
        if not folder.is_dir():
            raise ConfigurationError(f"the company has not left the folder {self.folder}")
        chain, found = "", list[Piece]()
        for path in sorted(path for path in folder.iterdir() if path.suffix != ".part"):
            identity = f"{self._name(path)}:{hashlib.sha256(self._content(path)).hexdigest()}"
            chain = hashlib.sha256(f"{chain}/{identity}".encode()).hexdigest()
            found.append(Piece(identity, chain))
        done = len(list(takewhile(lambda piece: piece.mark != mark, found)))
        yield from found if done == len(found) else found[done + 1 :]

    def read(self, paths: Paths, piece: Piece) -> Rows:
        name, digest = piece.identity.rsplit(":", 1)
        content = self._content(paths.feed / self.folder / name)
        if hashlib.sha256(content).hexdigest() != digest:
            raise ConfigurationError(f"{name} changed while it was being loaded: the next reading will take it whole")
        try:
            yield from self.rows(content)
        except Exception as error:  # the bytes come from outside: whatever they break is their fault
            raise RefusedError(f"{name!r} in {self.folder} cannot be read: {type(error).__name__}: {error}") from error

    def _name(self, path: Path) -> str:
        """For Linux a name is any bytes, and the ones that are not text could not be written in any table."""
        try:
            path.name.encode()
        except UnicodeEncodeError as error:
            raise RefusedError(f"the name of {path.name!r} in {self.folder} is not text") from error
        return path.name

    def _content(self, path: Path) -> bytes:
        """The file is looked at once it is open, because its name could lead to another one a moment later.

        A link could bring any file that Atlas is able to read, and a pipe would keep it waiting for ever.
        """
        largest = SourceSettings().largest_file_mb
        try:
            with open(path, "rb", opener=lambda name, flags: os.open(name, flags | os.O_NOFOLLOW | os.O_NONBLOCK)) as file:
                found = os.fstat(file.fileno())
                if not stat.S_ISREG(found.st_mode):
                    raise RefusedError(f"{path.name!r} in {self.folder} is not a plain file")
                if found.st_size > largest << 20:
                    raise RefusedError(f"{path.name!r} in {self.folder} is larger than {largest} MB, the limit of ATLAS_SOURCES_LARGEST_FILE_MB")
                return file.read(found.st_size)
        except OSError as error:
            raise RefusedError(f"{path.name!r} in {self.folder} cannot be opened as a plain file: {error.strerror}") from error


def from_spreadsheet(content: bytes) -> Rows:
    """CSV as a spreadsheet in Spanish writes it: semicolons between columns, and a comma for the decimals."""
    rows = csv.DictReader(io.StringIO(content.decode("utf-8-sig")), delimiter=";")
    for row in rows:
        if None in row:
            raise ValueError(f"line {rows.line_num} has more values than columns")
        yield {name: value.replace(",", ".") if value and _DECIMAL_COMMA.fullmatch(value) else value for name, value in row.items()}


def from_parquet(content: bytes) -> Rows:
    for batch in pq.ParquetFile(pa.BufferReader(content)).iter_batches():  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
        yield from batch.to_pylist()  # pyright: ignore[reportUnknownMemberType]
