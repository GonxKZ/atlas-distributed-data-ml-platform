"""Events in the format of OpenLineage, stored where nobody can lose them and read back as they were."""

from __future__ import annotations

from typing import Any

from openlineage.client.event_v2 import InputDataset, Job, OutputDataset, Run, RunEvent, RunState
from openlineage.client.facet_v2 import DatasetFacet, dataset_version_dataset
from openlineage.client.serde import Serde
from sqlalchemy import Engine, create_engine, select

from atlas.core import lineage
from atlas.core.control import CONTROL, lineage_events
from atlas.lineage.emitter import PRODUCER, ControlEmitter, from_openlineage, to_openlineage

EVENT = lineage.LineageEvent(
    "train", "5a1f2c1e-0000-4000-8000-000000000001", lineage.RunState.COMPLETE, 1_780_000_000_000_001,
    (lineage.table("gold.training_set", 42), lineage.source("orders")), (lineage.model("late_delivery", 7),),
)  # fmt: skip


def _control(*, tables: bool = True) -> Engine:
    engine = create_engine("sqlite://").execution_options(schema_translate_map={"control": None})
    if tables:
        CONTROL.create_all(engine)
    return engine


def _comparable(event: dict[str, Any]) -> dict[str, Any]:
    """Without the empty groups that the library adds and without who signs each version, which is the library itself."""
    for item in (*event["inputs"], *event["outputs"]):
        for empty in ("inputFacets", "outputFacets"):
            assert not item.pop(empty, None)
        assert item["facets"].get("version", {"_producer": "nobody"}).pop("_producer")
    return event


def test_an_event_is_what_the_library_of_the_standard_writes() -> None:
    def version(number: str) -> dict[str, DatasetFacet]:
        return {"version": dataset_version_dataset.DatasetVersionDatasetFacet(datasetVersion=number)}

    theirs = RunEvent(
        eventType=RunState.COMPLETE,
        eventTime="2026-05-28T20:26:40.000001+00:00",
        run=Run(runId=EVENT.run_id),
        job=Job(namespace="atlas", name="train"),
        inputs=[InputDataset("iceberg://atlas", "gold.training_set", facets=version("42")), InputDataset("source://atlas", "orders")],
        outputs=[OutputDataset("mlflow://atlas", "models/late_delivery", facets=version("7"))],
        producer=PRODUCER,
    )
    assert _comparable(to_openlineage(EVENT)) == _comparable(Serde.to_dict(theirs))


def test_an_event_comes_back_whole() -> None:
    engine = _control()
    ControlEmitter(engine).emit(EVENT)
    with engine.connect() as connection:
        row = connection.execute(select(lineage_events)).one()
    assert (row.job, row.run_id) == ("train", EVENT.run_id)
    assert from_openlineage(row.event) == EVENT
    assert from_openlineage(row.event).inputs[0].version == "42"


def test_losing_an_event_does_not_stop_anybody() -> None:
    ControlEmitter(_control(tables=False)).emit(EVENT)
