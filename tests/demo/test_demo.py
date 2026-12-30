"""The run from end to end, in a small world and with every step done twice."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable, Generator, Iterator
from contextlib import closing, contextmanager, suppress
from itertools import groupby
from pathlib import Path
from typing import Any

import pytest
from pyiceberg.table import StaticTable
from sqlalchemy import select

from atlas.core import control
from atlas.core.clock import DAY, ManualClock
from atlas.core.errors import ConfigurationError, ConflictError, RefusedError
from atlas.core.settings import Paths, Profile
from atlas.demo.commands import clear
from atlas.demo.steps import SMALLEST, Plan, plan, run
from atlas.demo.summary import Summary, text
from atlas.events import api as events
from atlas.features import api as features
from atlas.ingestion import api as ingestion
from atlas.lake import api as lake
from atlas.models import api as models
from atlas.runtime import Runtime, open_runtime
from atlas.serving import api as serving
from atlas.transforms import api as transforms
from tests.conftest import FOLDER

pytestmark = pytest.mark.xdist_group("demo")
"""The run takes minutes, so one worker makes it once and has all the tests that look at it. It needs ``--dist loadgroup``."""

SMALL = plan(seed=10, days=24)
"""A small world whose candidate passes every gate, so that the run goes the whole way. In some others there is too little to tell it by."""

type Picture = dict[str, object]


def _versions(runtime: Runtime) -> dict[str, str]:
    """The file that describes the last version of each table. It is one query, however many tables there are."""
    with closing(sqlite3.connect(runtime.paths.lake / "catalog.db")) as catalog:
        rows = catalog.execute("select table_namespace, table_name, metadata_location from iceberg_tables").fetchall()
    return {f"{namespace}.{name}": location for namespace, name, location in rows}


def _rows(location: str) -> list[str]:
    return sorted(repr(row) for row in StaticTable.from_metadata(location).scan().to_arrow().to_pylist())


STATE = (control.extraction_marks, control.publisher_cursors, control.prediction_outbox, control.decision_costs, control.hub_rates)
"""What decides how the platform behaves, together with who is in service. The records of what was run, and of who gave each
order, do grow with every repetition: that is what they are for."""


def _state(runtime: Runtime) -> Picture:
    with runtime.control.connect() as connection:
        queries = {table.name: select(*(column for column in table.columns if column.name != "updated_at")) for table in STATE}
        rows = {name: sorted(repr(tuple(row)) for row in connection.execute(query)) for name, query in queries.items()}
    return {**rows, "in service": models.champion(runtime), "in the shadow": models.shadow(runtime)}


class Twice:
    """Repeats every step as soon as it ends, and looks whether something has changed."""

    def __init__(self) -> None:
        self.repeated: dict[str, int] = {}

    def __call__(self, name: str, runtime: Runtime, do: Callable[[], Any]) -> Any:
        answer = do()
        tables, state = _versions(runtime), _state(runtime)
        with suppress(ConflictError, RefusedError):  # who enters the service is decided once, and the second order is told so
            do()
        for table, location in _versions(runtime).items():
            assert location == tables[table] or _rows(location) == _rows(tables[table]), f"{name} left another {table}"
        assert _state(runtime) == state, name
        self.repeated[name] = self.repeated.get(name, 0) + 1
        return answer

    def function(self, module: Any, name: str) -> Callable[..., Any]:
        """The same function of a module, done twice."""
        original = getattr(module, name)

        def repeated(runtime: Runtime, *arguments: Any, **options: Any) -> Any:
            return self(name, runtime, lambda: original(runtime, *arguments, **options))

        return repeated


class _Repeated:
    """An object whose methods are done twice."""

    def __init__(self, twice: Twice, runtime: Runtime, original: Any, *names: str) -> None:
        self._twice, self._runtime, self._original, self._names = twice, runtime, original, names

    def __getattr__(self, name: str) -> Any:
        found = getattr(self._original, name)

        def repeated(*arguments: Any) -> Any:
            return self._twice(f"{type(self._original).__name__}.{name}", self._runtime, lambda: found(*arguments))

        return repeated if name in self._names else found


@pytest.fixture(scope="module")
def twice() -> Twice:
    return Twice()


@pytest.fixture(scope="module")
def ended(tmp_path_factory: pytest.TempPathFactory, twice: Twice) -> Iterator[tuple[Runtime, Summary]]:
    patch, clock = pytest.MonkeyPatch(), ManualClock(SMALL.spec.live_from)
    for module, names in (
        (lake, ("migrate", "maintain")),
        (ingestion, ("ingest",)),
        (transforms, ("transform", "publish_gold")),
        (features, ("rebuild_history", "check_parity")),
        (models, ("train", "register", "evaluate", "approve", "promote", "start_shadow", "rollback")),
    ):
        for name in names:
            patch.setattr(module, name, twice.function(module, name))
    open_stream, open_publisher, open_predictor = events.light_stream, features.open_publisher, serving.open_predictor

    @contextmanager
    def publisher(runtime: Runtime) -> Generator[Any]:
        with open_publisher(runtime) as original:
            yield _Repeated(twice, runtime, original, "run_once")

    @contextmanager
    def predictor(runtime: Runtime) -> Generator[Any]:
        with open_predictor(runtime) as original:
            yield _Repeated(twice, runtime, original, "predict")

    def stream(runtime: Runtime) -> Any:
        return _Repeated(twice, runtime, open_stream(runtime), "run_once")

    patch.setattr(events, "light_stream", stream)
    patch.setattr(features, "open_publisher", publisher)
    patch.setattr(serving, "open_predictor", predictor)
    with open_runtime(profile=Profile.LIGHT, paths=Paths(tmp_path_factory.mktemp("demo") / FOLDER), clock=clock) as runtime:
        yield runtime, run(runtime, clock, SMALL, lambda _: None)
    patch.undo()


def test_every_step_can_be_repeated(ended: tuple[Runtime, Summary], twice: Twice) -> None:
    assert twice.repeated.keys() == {
        "migrate", "ingest", "transform", "publish_gold", "rebuild_history", "maintain", "check_parity",
        "train", "register", "evaluate", "approve", "promote", "start_shadow", "rollback",
        "LightStream.run_once", "PublisherProcess.run_once", "Predictor.predict",
    }  # fmt: skip


def test_the_summary_counts_what_the_tables_have(ended: tuple[Runtime, Summary]) -> None:
    runtime, summary = ended
    assert summary.old_readings == runtime.lake.read("bronze.scan_history").num_rows > 0
    assert summary.messages == runtime.lake.read("bronze.events").num_rows > summary.heartbeats > 0
    assert sum(summary.rejected.values()) == runtime.lake.read("bronze.rejected").num_rows
    assert summary.windows == runtime.lake.read("gold.windows_live").num_rows > 0
    assert summary.answers == runtime.lake.read("gold.predictions", where="shadow_of is null").num_rows > 0
    training = runtime.lake.read("gold.training_set").num_rows
    assert 0 < sum(summary.rows.values()) <= training
    assert summary.differences == 0
    assert summary.compared > 0


def test_the_ceiling_is_above_everybody(ended: tuple[Runtime, Summary]) -> None:
    _, summary = ended
    assert summary.auc.keys() == {"rate of the hub", "rate of the courier", summary.recipe, "the truth"}
    assert 0.5 < summary.auc["the truth"] < 1


def test_the_wrong_union_was_stopped_by_time(ended: tuple[Runtime, Summary]) -> None:
    _, summary = ended
    assert summary.gates[3]["time"] is False
    assert summary.gates[1] == dict.fromkeys(summary.gates[1], True)


def test_the_candidate_answered_until_somebody_went_back(ended: tuple[Runtime, Summary]) -> None:
    runtime, summary = ended
    assert [version for _, version in summary.in_service] == [1, 2, 1]
    assert models.champion(runtime) == 1
    answered = runtime.lake.read("gold.predictions", columns=["requested_at", "model_version"], where="shadow_of is null").to_pylist()
    versions = [version for version, _ in groupby(row["model_version"] for row in sorted(answered, key=lambda row: row["requested_at"]))]
    assert versions == [1, 2, 1], "the first answer after each order already is of the version that it put"


def test_the_summary_can_be_read_by_a_person_and_by_a_program(ended: tuple[Runtime, Summary]) -> None:
    _, summary = ended
    said = text(summary)
    for name in ("readings", "rejected", "windows", "rows", "AUC", "gates", "parity"):
        assert name in said
    printed = json.loads(summary.as_json())
    assert printed["differences"] == 0
    assert printed["rejected"] == summary.rejected


def test_the_days_are_shared_out_as_in_the_large_one() -> None:
    whole = plan(seed=7, days=60)
    days = [(block.end - block.start) // DAY for block in (whole.split.training, whole.split.validation, whole.split.test)]
    assert days == [21, 5, 9]
    assert (whole.split.training.start - whole.spec.start) // DAY == 14
    assert (whole.spec.live_from - whole.split.test.end) // DAY == 3
    assert whole.spec.live_from == whole.spec.start + 58 * DAY
    for days_of_world in range(SMALLEST, 61):
        small = plan(seed=1, days=days_of_world)
        assert small.spec.live_from - small.split.test.end == 3 * DAY
        assert small.split.training.start > small.spec.start
    with pytest.raises(ConfigurationError, match=str(SMALLEST)):
        plan(seed=1, days=SMALLEST - 1)


def test_only_what_another_run_left_is_deleted(tmp_path: Path) -> None:
    folder = tmp_path / "demo"
    clear(folder)
    (folder / "lake").mkdir()
    (folder / "lake" / "table").write_text("old")
    clear(folder)
    assert not (folder / "lake").exists()

    photos = tmp_path / "photos"
    photos.mkdir()
    (photos / "holiday.jpg").write_text("not ours")
    with pytest.raises(RefusedError, match="photos"):
        clear(photos)
    assert (photos / "holiday.jpg").read_text() == "not ours"


def test_a_plan_is_for_one_world() -> None:
    assert isinstance(SMALL, Plan)
    assert plan(seed=11, days=24) != SMALL
