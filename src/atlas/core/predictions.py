"""What the company asks and what the service answers. The JSON of the API is exactly this."""

from __future__ import annotations

import hashlib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Annotated, Final, cast

import pyarrow as pa
from pydantic import AfterValidator, AwareDatetime, BaseModel, ConfigDict, Field

from atlas.core.clock import Micros, from_datetime
from atlas.core.tables import OTHER_TABLES


class ParcelType(StrEnum):
    """The position is the code that a model receives, so new types go at the end. The contracts of orders and rates name the same ones."""

    ENVELOPE = "envelope"
    SMALL = "small"
    MEDIUM = "medium"
    LARGE = "large"
    PALLET = "pallet"


class Decision(StrEnum):
    KEEP = "keep"
    REASSIGN = "reassign"
    HOLDOUT = "holdout"
    """It should be reassigned and it is left alone on purpose, to see what happens without the model."""
    FALLBACK = "fallback"
    """No model answered. The score is the historical rate of the hub."""


HOLDOUT_SHARE: Final = 0.1
"""Part of the parcels worth reassigning that is left alone. dbt receives it as a variable to write the weights."""


@dataclass(frozen=True, slots=True)
class DecisionCost:
    """What each mistake costs for one type of parcel. The rates in force are in ``control.decision_costs``."""

    late_penalty: float
    reassign_cost: float


def left_alone(parcel_id: str) -> bool:
    """Whether the parcel is one of those that nobody touches. Its id decides, so asking again never changes the answer."""
    draw = int.from_bytes(hashlib.sha256(f"holdout {parcel_id}".encode()).digest()[:8], "big")
    return draw < HOLDOUT_SHARE * 2**64


def decide(parcel_id: str, score: float, cost: DecisionCost) -> Decision:
    """Reassign when waiting is expected to cost more than reassigning."""
    if score * cost.late_penalty <= cost.reassign_cost:
        return Decision.KEEP
    return Decision.HOLDOUT if left_alone(parcel_id) else Decision.REASSIGN


def outcome_weight(decision: Decision | None) -> float:
    """How many parcels an outcome stands for when a model learns from it or is judged by it.

    Acting on a prediction hides what would have happened without it. A reassigned parcel counts for nothing and
    the few that were left alone stand for all of them, so the weighted rows look like a world without the model.
    ``None`` is a parcel from before the platform.
    """
    if decision is Decision.REASSIGN:
        return 0.0
    return 1 / HOLDOUT_SHARE if decision is Decision.HOLDOUT else 1.0


def _in_utc(value: datetime) -> datetime:
    """The last hours of the year 9999 and the first ones of the year 1 are out of the calendar in some time zones."""
    try:
        value.astimezone(UTC)
    except OverflowError:
        raise ValueError("this date does not exist in UTC") from None
    return value


type CompanyId = Annotated[int, Field(ge=1, le=(1 << 31) - 1)]
"""A hub, a courier or a zone, with the 32 bits that the contracts of the company and the tables give them."""


class PredictionRequest(BaseModel):
    """``request_id`` makes a repeated call harmless. The service stamps the time: a caller could have a wrong clock.

    Its limits are those of the contract of orders. What passes here stays in the lake for ever, so it has to be of use.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    request_id: Annotated[str, Field(min_length=1, max_length=64, pattern=r"^[!-~]+$")]
    """Printable ASCII without spaces. Gold makes up ids with a space for the parcels that nobody asked for."""
    parcel_id: Annotated[str, Field(min_length=1, max_length=32)]
    hub_id: CompanyId
    courier_id: CompanyId
    zone_id: CompanyId
    distance_km: Annotated[float, Field(ge=0, le=200, allow_inf_nan=False)]
    parcel_type: ParcelType
    promised_at: Annotated[AwareDatetime, AfterValidator(_in_utc)]


class Prediction(BaseModel):
    model_config = ConfigDict(frozen=True)

    prediction_id: str
    request_id: str
    score: Annotated[float, Field(ge=0, le=1)]
    decision: Decision
    model: str
    version: int | None
    """None when the answer is the fallback."""


class PredictionRecord(BaseModel):
    """One row of ``gold.predictions``: what was asked, what the model received and what was answered.

    The service leaves its JSON in ``control.prediction_outbox`` and the publisher takes it to the lake. Parity, drift,
    performance and the trace read it from there, so its columns are fixed here and nowhere else.
    """

    model_config = ConfigDict(frozen=True, allow_inf_nan=False)

    prediction_id: str
    request_id: str
    parcel_id: str
    hub_id: int
    courier_id: int
    zone_id: int
    requested_at: Micros
    feature_service: str | None
    model_name: str
    model_version: int | None
    model_sha256: str | None
    request_inputs: Mapping[str, str]
    """``distance_km``, ``parcel_type`` and ``promised_at`` as they arrived."""
    joined_values: Mapping[str, float | None]
    """By column, ``<view>__<feature>``, before any expiry."""
    joined_event_at: Mapping[str, Micros | None]
    """By view. None when the key had no row."""
    joined_available_at: Mapping[str, Micros | None]
    vector: tuple[float | None, ...]
    """What the model received, in the order of the service. Empty in a fallback."""
    score: float
    decision: Decision
    shadow_of: str | None
    """The prediction that did answer, if this one is of a model in the shadow."""
    latency_ms: float
    service_version: str


def records_table(records: Iterable[PredictionRecord]) -> pa.Table:
    schema = next(spec.schema for spec in OTHER_TABLES if spec.name == "gold.predictions")
    return pa.Table.from_pylist([_row(record) for record in records], schema=schema)


def read_records(rows: pa.Table) -> list[PredictionRecord]:
    """What ``records_table`` wrote, back from the lake."""
    return [PredictionRecord.model_validate({name: _micros(value) for name, value in row.items()}) for row in rows.to_pylist(maps_as_pydicts="strict")]


def _micros(value: object) -> object:
    if isinstance(value, datetime):
        return from_datetime(value)
    return {name: _micros(inner) for name, inner in cast("dict[str, object]", value).items()} if isinstance(value, dict) else value


def _row(record: PredictionRecord) -> dict[str, object]:
    """Arrow builds a map from a list of pairs, not from a dictionary."""
    fields: dict[str, object] = record.model_dump(mode="json")
    return {name: list(cast("dict[str, object]", value).items()) if isinstance(value, dict) else value for name, value in fields.items()}
