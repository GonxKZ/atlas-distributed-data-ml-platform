"""Joins over Arrow tables that are already in memory. It is a tool for a function, not a place where data lives."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager

import duckdb
import pyarrow as pa


@contextmanager
def over(**tables: pa.Table) -> Generator[duckdb.DuckDBPyConnection]:
    """A DuckDB of its own that knows each table by its name. Its zone is UTC, like everything in Atlas."""
    with duckdb.connect() as connection:
        connection.execute("set TimeZone = 'UTC'")
        for name, rows in tables.items():
            connection.register(name, rows)
        yield connection
