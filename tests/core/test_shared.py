"""Tables, matrix, control schema, identifiers and discovery."""

from __future__ import annotations

import sys
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path
from random import Random
from typing import Any
from uuid import UUID

import numpy as np
import pyarrow as pa
import pytest
from pydantic import ValidationError
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.transforms import DayTransform, IdentityTransform
from sqlalchemy import create_engine, insert, select

from atlas.core import control, keys
from atlas.core.checks import CheckResult, Dimension, save_checks
from atlas.core.clock import DAY, HOUR, SECOND, from_datetime, midnight, to_datetime, utc_day
from atlas.core.errors import ConfigurationError
from atlas.core.features import MISSING, Entity, FeatureService, FeatureView, JoinedView, Reads, RequestBlock, TrainingSet
from atlas.core.models import LABEL_CLOSES_AFTER, ModelEvent, Period, Split
from atlas.core.plugins import discover
from atlas.core.predictions import (
    HOLDOUT_SHARE,
    Decision,
    DecisionCost,
    PredictionRecord,
    PredictionRequest,
    decide,
    outcome_weight,
    read_records,
    records_table,
)
from atlas.core.tables import (
    BUILT_TABLES,
    OTHER_TABLES,
    STREAM_TABLES,
    Policy,
    TableSpec,
    columns,
    feature_history,
    feature_log,
    landing,
    policy_of,
    training_table,
)
from atlas.features.matrix import build_matrix

SPECS = (
    *STREAM_TABLES,
    *OTHER_TABLES,
    *BUILT_TABLES,
    training_table({"hub_activity_v1": ("incidents", "loaded")}),
    feature_log("hub_activity_v1", ("incidents", "loaded")),
    feature_history("hub_activity_v1", ("incidents", "loaded")),
    landing("orders", columns(("parcel_id", pa.string()))),
)


@pytest.mark.parametrize("spec", SPECS, ids=lambda spec: spec.name)
def test_every_table_of_the_contract_can_be_created_and_written(spec: TableSpec, tmp_path: Path) -> None:
    assert set(spec.key) <= set(spec.schema.names)
    assert set(spec.order) <= set(spec.schema.names)
    catalog = SqlCatalog("light", uri=f"sqlite:///{tmp_path}/catalog.db", warehouse=f"file://{tmp_path}/lake")
    catalog.create_namespace(spec.name.split(".")[0])
    table = catalog.create_table(spec.name, spec.schema, properties={"format-version": "2", **spec.properties})
    assert policy_of(table.properties) == Policy(spec.name, spec.writer, spec.day, spec.keep_days, spec.snapshot_days)
    assert policy_of({"owner": "somebody else"}) is None
    if spec.day:
        assert spec.schema.field(spec.day).type == pa.timestamp("us", tz="UTC")
        with table.update_spec() as update:
            update.add_field(spec.day, DayTransform(), f"{spec.day}_day")
    with table.update_sort_order() as update:
        for name in spec.order:
            update.asc(name, IdentityTransform())
    assert [table.schema().find_column_name(field.source_id) for field in table.sort_order().fields] == list(spec.order)
    row = {field.name: _sample(field) for field in spec.schema}
    table.append(pa.Table.from_pylist([row], schema=spec.schema))
    assert table.scan().to_arrow().cast(spec.schema).to_pylist() == [row]


def _sample(field: pa.Field[Any]) -> object:
    kind: pa.DataType = field.type
    if field.nullable and not pa.types.is_map(kind):
        return None
    if pa.types.is_map(kind):
        return [("a", _scalar(kind.item_type))]
    return [1.0, 2.5] if pa.types.is_list(kind) else _scalar(kind)


def _scalar(kind: pa.DataType) -> object:
    now = datetime(2026, 12, 28, 10, 30, 0, 123456, tzinfo=UTC)
    if pa.types.is_timestamp(kind):
        return now
    if pa.types.is_date(kind):
        return now.date()
    if pa.types.is_string(kind):
        return "x"
    if pa.types.is_binary(kind):
        return b"\xc3\x01"
    if pa.types.is_boolean(kind):
        return True
    return 1.5 if pa.types.is_floating(kind) else 1


HUB = FeatureView("hub_activity_v1", Entity.HUB, ("incidents", "loaded"), 2 * HOUR, "gold.windows_live", Reads.APPENDS, "window_end", "events")
RATE = FeatureView("courier_history_v1", Entity.COURIER, ("late_rate_28d",), 2 * DAY, "gold.courier_daily", Reads.PUBLISHED, "event_at")
SERVICE = FeatureService("late_delivery_v1", ("distance_km", "local_hour", "weekday", "hours_to_promise", "parcel_type"), (HUB, RATE))


def test_a_block_and_its_rows_one_by_one_give_the_same_matrix() -> None:
    random, n = np.random.default_rng(3), 200
    requested = 1_780_000_000_000_000 + random.integers(0, 90 * DAY, n)
    gone = random.random(n) < 0.1
    hub_at = np.where(gone, MISSING, requested - random.integers(0, 4 * HOUR, n))
    block = RequestBlock(
        requested, requested + random.integers(HOUR, 10 * HOUR, n), random.gamma(3, 2, n), random.choice(["small", "pallet", "new"], n).tolist()
    )
    joined = {
        HUB.name: JoinedView(hub_at, hub_at, random.random((n, 2))),
        RATE.name: JoinedView(requested - DAY, requested - DAY, random.random((n, 1))),
    }
    whole = build_matrix(block, joined, SERVICE)
    assert whole.shape == (n, len(SERVICE.columns))
    for i in range(n):
        one = RequestBlock(block.requested_at[i : i + 1], block.promised_at[i : i + 1], block.distance_km[i : i + 1], [block.parcel_type[i]])
        cut = {name: JoinedView(v.event_at[i : i + 1], v.available_at[i : i + 1], v.values[i : i + 1]) for name, v in joined.items()}
        np.testing.assert_array_equal(build_matrix(one, cut, SERVICE)[0], whole[i])
    old = gone | (requested - np.where(gone, 0, hub_at) > HUB.ttl)
    np.testing.assert_array_equal(np.isnan(whole[:, SERVICE.columns.index("hub_activity_v1__incidents")]), old)


def _set(n: int) -> TrainingSet:
    at = 1_780_000_000_000_000 + np.arange(n) * HOUR
    block = RequestBlock(at, at + 6 * HOUR, np.linspace(1, 9, n), ["small", "pallet"] * (n // 2))
    joined = {HUB.name: JoinedView(at - HOUR, at - HOUR, np.ones((n, 2))), RATE.name: JoinedView(at - DAY, at - DAY, np.full((n, 1), np.nan))}
    names = [f"r{i}" for i in range(n)]
    return TrainingSet(
        names, [f"P{i}" for i in range(n)], block, {Entity.HUB: np.ones(n, np.int64)}, joined, np.zeros(n), np.ones(n), at + 3 * DAY, {"gold.training_set": 5}
    )


def test_a_part_of_a_training_set_keeps_its_rows_together_and_has_its_own_identity() -> None:
    whole = _set(10)
    odd = whole.select(np.arange(10) % 2 == 1)
    assert (len(odd), odd.parcel_id, odd.requests.parcel_type) == (5, ["P1", "P3", "P5", "P7", "P9"], ["pallet"] * 5)
    np.testing.assert_array_equal(odd.joined[HUB.name].event_at, whole.joined[HUB.name].event_at[1::2])
    assert build_matrix(odd.requests, odd.joined, SERVICE).shape == (5, len(SERVICE.columns))
    assert whole.digest() == _set(10).digest() == whole.select(np.ones(10, bool)).digest()
    changed = _set(10)
    changed.joined[HUB.name].available_at[3] += 1
    assert len({whole.digest(), odd.digest(), changed.digest()}) == 3


def test_a_split_leaves_time_for_the_labels_to_close() -> None:
    first, day = Period(0, 10 * DAY), 10 * DAY
    good = Split(first, Period(day + LABEL_CLOSES_AFTER, 2 * day), Period(3 * day, 4 * day))
    assert good.test.start - good.validation.end >= LABEL_CLOSES_AFTER
    with pytest.raises(ValueError, match="before the labels"):
        Split(first, Period(day + LABEL_CLOSES_AFTER - 1, 2 * day), Period(3 * day, 4 * day))
    with pytest.raises(ValueError, match="must end after"):
        Period(5, 5)


def test_a_prediction_reaches_the_lake_through_its_json() -> None:
    record = PredictionRecord(
        prediction_id="p1",
        request_id="r1",
        parcel_id="P1",
        hub_id=1,
        courier_id=2,
        zone_id=3,
        requested_at=1_780_000_000_123_456,
        feature_service="late_delivery_v1",
        model_name="late_delivery",
        model_version=1,
        model_sha256="0" * 64,
        request_inputs={"distance_km": "7.4", "parcel_type": "small", "promised_at": "2026-12-28T18:00:00Z"},
        joined_values={"hub_activity_v1__incidents": 3.0, "courier_history_v1__late_rate_28d": None},
        joined_event_at={"hub_activity_v1": 1_780_000_000_000_000, "courier_history_v1": None},
        joined_available_at={"hub_activity_v1": 1_780_000_000_000_001, "courier_history_v1": None},
        vector=(7.4, 3.0, None),
        score=0.25,
        decision=Decision.HOLDOUT,
        shadow_of=None,
        latency_ms=4.2,
        service_version="0.1.0",
    )
    schema = next(spec.schema for spec in OTHER_TABLES if spec.name == "gold.predictions")
    assert list(PredictionRecord.model_fields) == schema.names
    written = records_table([PredictionRecord.model_validate_json(record.model_dump_json())])
    assert read_records(written) == [record]
    row: dict[str, Any] = written.to_pylist()[0]
    assert (row["requested_at"], row["decision"], row["vector"]) == (to_datetime(1_780_000_000_123_456), "holdout", [7.4, 3.0, None])
    assert dict(row["joined_event_at"]) == {"hub_activity_v1": to_datetime(1_780_000_000_000_000), "courier_history_v1": None}
    with pytest.raises(ValidationError):
        PredictionRecord.model_validate({**record.model_dump(), "score": float("nan")})


def test_the_record_of_a_model_has_the_columns_of_its_table() -> None:
    assert [column.name for column in control.model_events.columns if column.name != "id"] == list(ModelEvent.model_fields)


def test_a_parcel_is_reassigned_when_waiting_costs_more_and_one_in_ten_is_left_alone() -> None:
    small = DecisionCost(late_penalty=9, reassign_cost=3.2)
    assert decide("P000123", 0.31, small) is Decision.KEEP
    answers = [decide(f"P{number:06}", 0.40, small) for number in range(20_000)]
    assert set(answers) == {Decision.REASSIGN, Decision.HOLDOUT}
    assert answers.count(Decision.HOLDOUT) / len(answers) == pytest.approx(HOLDOUT_SHARE, abs=0.007)
    assert decide("P000123", 0.40, small) is decide("P000123", 0.99, small)


def test_the_local_hour_follows_the_change_of_time() -> None:
    summer, winter = from_datetime(datetime(2026, 7, 1, 8, tzinfo=UTC)), from_datetime(datetime(2026, 12, 1, 8, tzinfo=UTC))
    at = np.array([summer, winter])
    block = RequestBlock(at, at, np.zeros(2), ["small", "small"])
    assert build_matrix(block, {}, FeatureService("x", ("local_hour",), ())).ravel().tolist() == [10.0, 9.0]


def test_the_control_schema_works_without_schemas_and_gives_back_utc() -> None:
    engine = create_engine("sqlite://").execution_options(schema_translate_map={"control": None})
    control.CONTROL.create_all(engine)
    moment = datetime(2026, 12, 28, 11, 0, tzinfo=timezone(timedelta(hours=1)))
    with engine.begin() as connection:
        connection.execute(
            insert(control.model_events).values(
                model="late_delivery",
                version=1,
                sha256="0" * 64,
                recipe="courier_rate",
                event="approved",
                actor="g",
                reason="r",
                gate_report={"ok": True},
                at=moment,
            )
        )
        row = connection.execute(select(control.model_events)).one()
    assert row.at == moment
    assert row.at.tzinfo is UTC
    assert row.gate_report == {"ok": True}


def test_a_check_keeps_its_dimension_and_its_limit() -> None:
    engine = create_engine("sqlite://").execution_options(schema_translate_map={"control": None})
    control.CONTROL.create_all(engine)
    save_checks(engine, [CheckResult("i1", Dimension.COMPLETENESS, "bronze.events", passed=False, blocking=True, detail="2 gaps", observed=2, limit=0)], 5)
    with engine.connect() as connection:
        row = connection.execute(select(control.check_results)).one()
    assert (row.dimension, row.passed, row.observed, row.partition) == ("completeness", False, 2.0, None)


REQUEST: dict[str, Any] = {
    "request_id": "r1",
    "parcel_id": "P1",
    "hub_id": 1,
    "courier_id": 2,
    "zone_id": 3,
    "distance_km": 7.4,
    "parcel_type": "small",
    "promised_at": "2026-12-28T18:00:00Z",
}


@pytest.mark.parametrize(
    "wrong",
    [
        {"distance_km": 7400},
        {"distance_km": float("nan")},
        {"promised_at": "2026-12-28T18:00:00"},
        {"promised_at": "9999-12-31T23:59:59.999999-12:00"},
        {"promised_at": "0001-01-01T00:00:00+12:00"},
        {"hub_id": 0},
        {"hub_id": 1 << 31},
        {"courier_id": 1 << 31},
        {"zone_id": 1 << 31},
        {"parcel_type": "Small"},
        {"parcel_type": "unheard of"},
        {"request_id": "loading P1"},
        {"request_id": "r1\n"},
        {"request_id": "petición"},
        {"requested_at": "x"},
    ],
    ids=str,
)
def test_a_request_that_the_platform_could_not_use_is_refused(wrong: dict[str, object]) -> None:
    assert PredictionRequest.model_validate(REQUEST).promised_at.tzinfo is not None
    with pytest.raises(ValidationError):
        PredictionRequest.model_validate({**REQUEST, **wrong})


def test_the_limits_of_a_request_belong_to_it() -> None:
    largest = {"request_id": "!" + "~" * 63, "parcel_id": "P" * 32, "hub_id": (1 << 31) - 1, "distance_km": 200, "promised_at": "9999-12-31T23:59:59.999999Z"}
    assert PredictionRequest.model_validate({**REQUEST, **largest}).hub_id == 2_147_483_647


def test_the_weights_undo_what_the_decision_hides() -> None:
    random, n = np.random.default_rng(5), 200_000
    risk = random.beta(1.5, 7, n)
    late, flagged, spared = random.random(n) < risk, risk > 0.3, random.random(n) < HOLDOUT_SHARE
    decision = np.where(flagged, np.where(spared, Decision.HOLDOUT, Decision.REASSIGN), Decision.KEEP)
    weight = np.array([outcome_weight(Decision(d)) for d in decision])
    seen = np.where(decision == Decision.REASSIGN, False, late)
    assert abs(np.average(seen, weights=weight) / late.mean() - 1) < 0.03
    assert seen.mean() / late.mean() < 0.85
    assert outcome_weight(None) == outcome_weight(Decision.FALLBACK) == 1.0


def test_a_day_begins_at_its_midnight_in_utc() -> None:
    day = date(2026, 10, 25)
    assert to_datetime(midnight(day)) == datetime(2026, 10, 25, tzinfo=UTC)
    assert [utc_day(midnight(day) + shift) for shift in (-1, 0, DAY - 1, DAY)] == [date(2026, 10, 24), day, day, date(2026, 10, 26)]


def test_identifiers() -> None:
    now = from_datetime(datetime(2026, 12, 28, tzinfo=UTC))
    random = Random(1)
    first, second = keys.fresh_event_id(now, random), keys.fresh_event_id(now + SECOND, random)
    assert UUID(first).version == 7
    assert UUID(first).variant == "specified in RFC 4122"
    assert first < second
    assert to_datetime(int(UUID(first).hex[:12], 16) * 1000) == to_datetime(now)
    assert keys.natural_event_id("a", "b|c", "d", "1") != keys.natural_event_id("a|b", "c", "d", "1")
    assert keys.ingestion_key("orders", "1", "2026-01-01|2026-01-02") == keys.ingestion_key("orders", "1", "2026-01-01|2026-01-02")


def test_discovery_refuses_two_pieces_with_the_same_name(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    package = tmp_path / "some_views"
    package.mkdir()
    (package / "__init__.py").write_text("")
    source = "from atlas.core.features import *\nVIEW = FeatureView({!r}, Entity.HUB, ('x',), 1, 't', Reads.APPENDS, 'e')\n"
    (package / "a.py").write_text(source.format("one"))
    (package / "b.py").write_text(source.format("two"))
    monkeypatch.setattr(sys, "path", [str(tmp_path), *sys.path])
    assert set(discover("some_views", FeatureView)) == {"one", "two"}
    (package / "c.py").write_text(source.format("one"))
    for name in [name for name in sys.modules if name.startswith("some_views")]:
        del sys.modules[name]
    with pytest.raises(ConfigurationError, match="two FeatureView are called one"):
        discover("some_views", FeatureView)
