"""Addresses of what is kept in a file.

The name of a folder can have any character, and in an address ``?``, ``#`` and ``%`` mean something else.
"""

from __future__ import annotations

from pathlib import Path

from sqlalchemy import URL


def sqlite(file: Path) -> str:
    return URL.create("sqlite", database=str(file.resolve())).render_as_string()
