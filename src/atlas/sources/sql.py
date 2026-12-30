"""A table of the database of the company, read by the date of its last change."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from dataclasses import dataclass

from sqlalchemy import Engine, MetaData, Table, create_engine, select
from sqlalchemy.exc import SQLAlchemyError

from atlas.core.addresses import sqlite
from atlas.core.clock import Micros, to_datetime
from atlas.core.contracts import read_contract
from atlas.core.errors import ConfigurationError, RefusedError
from atlas.core.ports import Piece, Repeats
from atlas.core.settings import Paths
from atlas.sources.settings import SourceSettings


@dataclass(frozen=True, slots=True)
class SqlTable:
    """Each reading starts before the end of the previous one, because a long transaction shows old rows late.

    How long before is ``readingOverlapHours`` in the contract. The mark is the end of the interval, not the last date
    seen: a table that is quiet for a day does not make the next reading longer than it has to be.
    """

    name: str
    version: str
    contract: str
    table: str
    changed: str
    """Column with the date of the last change."""
    repeats: Repeats = Repeats.MAY_CHANGE

    def pieces(self, paths: Paths, mark: str | None, now: Micros) -> Iterator[Piece]:
        _address(paths)
        since = "" if mark is None else str(int(mark) - read_contract(self.contract).overlap)
        yield Piece(f"{since}/{now}", str(now))

    def read(self, paths: Paths, piece: Piece) -> Iterator[Mapping[str, object]]:
        since, until = piece.identity.split("/")
        engine = _engine(paths)
        try:
            yield from self._rows(engine, int(since) if since else None, int(until))
        except SQLAlchemyError as error:
            raise ConfigurationError(f"{self.name} cannot be read: {type(error).__name__}") from error
        except (ValueError, TypeError, ArithmeticError) as error:  # SQLite keeps any text in a column of dates
            raise RefusedError(f"{self.name} has a value that is not of its column: {error}") from error
        finally:
            engine.dispose()

    def _rows(self, engine: Engine, since: Micros | None, until: Micros) -> Iterator[Mapping[str, object]]:
        table = Table(self.table, MetaData(), autoload_with=engine)
        changed = table.c[self.changed]
        query = select(table).where(changed <= to_datetime(until)).order_by(changed)
        if since is not None:
            query = query.where(changed >= to_datetime(since))
        with engine.connect().execution_options(yield_per=5000) as connection:
            for row in connection.execute(query).mappings():
                yield dict(row)


def _engine(paths: Paths) -> Engine:
    """The address never goes into a message: it carries the password."""
    try:
        return create_engine(_address(paths))
    except (SQLAlchemyError, ImportError, ValueError) as error:
        raise ConfigurationError(f"ATLAS_SOURCES_COMPANY_URL is not the address of a database that Atlas can open: {type(error).__name__}") from error


def _address(paths: Paths) -> str:
    configured = SourceSettings().company_url
    if configured is not None:
        return configured.get_secret_value()
    file = paths.feed / "company.db"
    if not file.is_file():
        raise ConfigurationError("there is no database of the company: set ATLAS_SOURCES_COMPANY_URL or start the simulator")
    return sqlite(file)
