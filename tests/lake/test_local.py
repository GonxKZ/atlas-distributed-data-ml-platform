"""The lake of the light profile: tables that grow, batches that enter once, and references that move together."""

from __future__ import annotations

import threading
from collections.abc import Sequence
from pathlib import Path

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog

from atlas.core.clock import DAY, HOUR, ManualClock
from atlas.core.errors import ConfigurationError, ConflictError
from atlas.core.ports import ByContent, Numbered, RefMove
from atlas.core.tables import INSTANT, TableSpec, columns
from atlas.lake.local import LocalLake

T0 = 1_780_000_000_000_000 // DAY * DAY
NAME, KEY = "bronze.orders", ("parcel_id", "updated_at")
SPEC = TableSpec(
    NAME,
    columns(("parcel_id", pa.string()), ("updated_at", INSTANT), ("distance_km", pa.float64(), True), ("_batch_id", pa.string())),
    KEY,
    "test",
    "updated_at",
    30,
)


def _rows(items: Sequence[tuple[str, int, float]], batch: str = "b") -> pa.Table:
    return pa.Table.from_pylist([{"parcel_id": p, "updated_at": T0 + at, "distance_km": km, "_batch_id": batch} for p, at, km in items], schema=SPEC.schema)


@pytest.fixture
def clock() -> ManualClock:
    return ManualClock(T0)


@pytest.fixture
def lake(tmp_path: Path, clock: ManualClock) -> LocalLake:
    lake = LocalLake(tmp_path / "lake", clock)
    lake.ensure(SPEC)
    return lake


def _parcels(rows: pa.Table) -> list[str]:
    return sorted(str(parcel) for parcel in rows["parcel_id"].to_pylist())


def _ids(lake: LocalLake, at: int | str | None = None) -> list[str]:
    return _parcels(lake.read(NAME, at=at))


def test_a_table_is_born_with_its_policy_and_a_first_version(lake: LocalLake, tmp_path: Path) -> None:
    first = lake.head(NAME)
    assert first is not None
    assert lake.read(NAME).schema.equals(SPEC.schema)
    assert lake.names() == (NAME,)
    policy = lake.policy(NAME)
    assert policy is not None
    assert (policy.writer, policy.day, policy.keep_days) == ("test", "updated_at", 30)
    stored = SqlCatalog("atlas", uri=f"sqlite:///{tmp_path}/lake/catalog.db").load_table(NAME)
    assert [field.name for field in stored.spec().fields] == ["updated_at_day"]
    assert len(stored.sort_order().fields) == len(KEY)
    lake.ensure(SPEC)
    assert lake.head(NAME) == first
    assert len(lake.history(NAME)) == 1


def test_a_new_column_is_added_and_any_other_change_is_refused(lake: LocalLake) -> None:
    lake.append(NAME, _rows([("P1", 0, 1.0)]))
    wider = TableSpec(NAME, SPEC.schema.append(pa.field("note", pa.string())), KEY, "test", "updated_at", 60)
    lake.ensure(wider)
    assert lake.read(NAME)["note"].to_pylist() == [None]
    policy = lake.policy(NAME)
    assert policy is not None
    assert policy.keep_days == 60
    for change in (
        SPEC.schema,  # without the new column
        wider.schema.set(2, pa.field("distance_km", pa.string())),
        wider.schema.append(pa.field("weight", pa.float64(), nullable=False)),
    ):
        with pytest.raises(ConfigurationError, match=NAME):
            lake.ensure(TableSpec(NAME, change, KEY, "test", "updated_at", 60))


def test_a_commit_keeps_its_note_and_the_instant_of_the_platform(lake: LocalLake, clock: ManualClock) -> None:
    clock.advance_to(T0 + HOUR)
    snapshot = lake.append(NAME, _rows([("P1", 0, 1.0)]), note={"flink.job-id": "light"})
    newest, first = lake.history(NAME)
    assert (newest.id, newest.committed_at, newest.summary["flink.job-id"]) == (snapshot, T0 + HOUR, "light")
    assert first.committed_at == T0
    with pytest.raises(ValueError, match="distance_km"):
        lake.append(NAME, _rows([("P2", 0, 1.0)]).drop_columns(["distance_km"]))


def test_reading_an_old_version_a_few_columns_or_a_few_rows(lake: LocalLake) -> None:
    before = lake.append(NAME, _rows([("P1", 0, 1.0)]))
    lake.append(NAME, _rows([("P2", 5, 2.0)]))
    lake.tag(NAME, "published", before)
    assert (_ids(lake), _ids(lake, before), _ids(lake, "published")) == (["P1", "P2"], ["P1"], ["P1"])
    some = lake.read(NAME, columns=["parcel_id"], where="distance_km > 1.5")
    assert some.to_pylist() == [{"parcel_id": "P2"}]
    with pytest.raises(ConfigurationError, match="nobody"):
        lake.read(NAME, at="nobody")
    with pytest.raises(ConfigurationError, match=r"gold\.nothing"):
        lake.head("gold.nothing")


def test_added_gives_the_rows_since_a_version_or_the_whole_table(lake: LocalLake) -> None:
    first = lake.append(NAME, _rows([("P1", 0, 1.0)]))
    second = lake.append(NAME, _rows([("P2", 0, 1.0)]))
    last = lake.append(NAME, _rows([("P3", 0, 1.0)]))

    def added(since: int | None, until: int) -> list[str]:
        return _parcels(lake.added(NAME, since, until))

    assert added(first, last) == ["P2", "P3"]
    assert added(first, second) == ["P2"]
    assert added(last, last) == []
    assert added(None, second) == ["P1", "P2"]
    assert added(12345, last) == ["P1", "P2", "P3"], "a version that expired asks for everything again"


def test_a_batch_enters_once(lake: LocalLake) -> None:
    assert lake.append_once(NAME, _rows([("P1", 0, 1.0)]), Numbered("outbox", 3))
    assert not lake.append_once(NAME, _rows([("P1", 0, 1.0)]), Numbered("outbox", 3))
    assert lake.append_once(NAME, _rows([("P2", 0, 1.0)]), Numbered("another", 1))
    assert lake.append_once(NAME, _rows([("P3", 0, 1.0)], batch="f1"), ByContent("f1"))
    assert not lake.append_once(NAME, _rows([("P3", 0, 1.0)], batch="f1"), ByContent("f1"))
    assert _ids(lake) == ["P1", "P2", "P3"]


def test_a_correction_adds_a_version_and_keeps_the_old_one(lake: LocalLake) -> None:
    first = _rows([("P1", 0, 1.0), ("P2", 1, 1.0)])
    assert lake.append_new(NAME, first, KEY) == 2
    assert lake.append_new(NAME, first, KEY) == 0
    assert lake.append_new(NAME, _rows([("P1", 0, 1.0), ("P2", 9, 4.0)]), KEY) == 1
    assert _ids(lake) == ["P1", "P2", "P2"]
    assert lake.append_new(NAME, first.slice(0, 0), KEY) == 0


@pytest.mark.parametrize("write", ["append_once", "append_new"])
def test_a_commit_that_entered_without_an_answer_is_not_repeated(lake: LocalLake, monkeypatch: pytest.MonkeyPatch, write: str) -> None:
    commit, losses = SqlCatalog.commit_table, [1]

    def commit_and_lose(self: SqlCatalog, *args: object, **options: object) -> object:
        answer = commit(self, *args, **options)  # type: ignore[arg-type]
        if losses:
            losses.pop()
            raise OSError("the answer was lost")
        return answer

    monkeypatch.setattr(SqlCatalog, "commit_table", commit_and_lose)
    rows = _rows([("P1", 0, 1.0), ("P2", 0, 1.0)])
    if write == "append_new":
        lake.append_new(NAME, rows, KEY)
    else:
        lake.append_once(NAME, rows, Numbered("outbox", 1))
    assert not losses
    assert _ids(lake) == ["P1", "P2"]


def test_two_copies_of_the_same_step_write_once(tmp_path: Path, lake: LocalLake) -> None:
    gate, written = threading.Barrier(2), list[int]()

    def copy(size: int) -> None:
        mine = LocalLake(tmp_path / "lake", ManualClock(T0))
        rows = _rows([(f"Q{number}", number, 2.0) for number in range(size)])
        gate.wait()
        written.append(mine.append_new(NAME, rows, KEY))

    copies = [threading.Thread(target=copy, args=(size,)) for size in (8, 11)]
    for thread in copies:
        thread.start()
    for thread in copies:
        thread.join()
    assert sum(written) == 11
    assert len(_ids(lake)) == len(set(_ids(lake))) == 11


def test_replacing_leaves_exactly_the_new_rows(lake: LocalLake) -> None:
    old = lake.append(NAME, _rows([("P1", 0, 1.0), ("P2", 0, 2.0)]))
    lake.replace(NAME, _rows([("P3", 0, 1.0)]), where="distance_km < 1.5")
    assert _ids(lake) == ["P2", "P3"]
    lake.replace(NAME, _rows([("P4", 0, 1.0)]))
    assert _ids(lake) == ["P4"]
    assert _ids(lake, old) == ["P1", "P2"]


def test_references_move_together_or_not_at_all(lake: LocalLake) -> None:
    other = TableSpec("gold.labels", SPEC.schema, KEY, "test")
    lake.ensure(other)
    first = lake.append(NAME, _rows([("P1", 0, 1.0)]))
    second = lake.append(NAME, _rows([("P2", 0, 1.0)]))
    empty = lake.head("gold.labels")
    assert empty is not None
    lake.move_refs([RefMove(NAME, "published", "tag", None, first), RefMove("gold.labels", "published", "tag", None, empty)])
    assert lake.head(NAME, "published") == first
    with pytest.raises(ConflictError, match=r"gold\.labels"):
        lake.move_refs([RefMove(NAME, "published", "tag", first, second), RefMove("gold.labels", "published", "tag", None, empty)])
    assert lake.head(NAME, "published") == first
    lake.move_refs([RefMove(NAME, "main", "branch", second, first)])
    assert _ids(lake) == ["P1"]
    lake.append(NAME, _rows([("P5", 0, 1.0)]))
    assert _ids(lake) == ["P1", "P5"]
    lake.drop_ref(NAME, "published")
    lake.drop_ref(NAME, "published")
    assert lake.head(NAME, "published") is None
