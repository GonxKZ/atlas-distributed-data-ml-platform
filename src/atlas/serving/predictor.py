"""Joins what is online, builds the vector, asks the model and decides.

Whatever fails, whoever asks gets an answer: the historical rate of the hub, marked as a fallback. That includes an answer
that cannot be written down, because a parcel sent apart without a trace would look later like one that arrived on time by
itself. There is no deadline for the online store yet; the full profile will have one of 200 ms.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Mapping
from dataclasses import dataclass, field
from importlib.metadata import version

import numpy as np
from sqlalchemy import insert, select
from sqlalchemy.exc import IntegrityError, SQLAlchemyError

from atlas.core.clock import Micros, from_datetime, to_datetime
from atlas.core.control import decision_costs, hub_rates, prediction_outbox
from atlas.core.errors import AtlasError, ConfigurationError, ConflictError
from atlas.core.features import MISSING, Entity, RequestBlock
from atlas.core.keys import natural_event_id
from atlas.core.models import MODEL
from atlas.core.predictions import Decision, DecisionCost, Prediction, PredictionRecord, PredictionRequest, decide
from atlas.features.matrix import build_matrix
from atlas.models import api as models
from atlas.modules import LoadedModel
from atlas.runtime import Runtime

_VERSION = version("atlas-platform")
_log = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class _State:
    """Everything that an answer needs besides the online store. It is replaced whole, so no answer sees half a change."""

    champion: LoadedModel | None = None
    shadow: LoadedModel | None = None
    costs: Mapping[str, DecisionCost] = field(default_factory=dict[str, DecisionCost])
    rates: Mapping[int, float] = field(default_factory=dict[int, float])


class Predictor:
    def __init__(self, runtime: Runtime) -> None:
        self._runtime, self._state = runtime, _State()
        self.refresh()

    @property
    def version(self) -> int | None:
        return _version(self._state.champion)

    @property
    def ready(self) -> bool:
        """Whether it knows what to say when no model can answer."""
        return bool(self._state.rates)

    def refresh(self) -> bool:
        old = self._state
        with self._runtime.control.connect() as connection:
            prices, rates = connection.execute(select(decision_costs)).all(), connection.execute(select(hub_rates)).all()
        self._state = new = _State(
            self._loaded(models.champion(self._runtime), old, instead=old.champion),
            self._loaded(models.shadow(self._runtime), old, instead=None),
            {row.parcel_type: DecisionCost(row.late_penalty, row.reassign_cost) for row in prices},
            {row.hub_id: row.late_rate for row in rates},
        )
        return (_version(new.champion), _version(new.shadow)) != (_version(old.champion), _version(old.shadow))

    def predict(self, request: PredictionRequest) -> Prediction:
        begun, now, state = time.perf_counter(), self._runtime.clock.now(), self._state
        try:
            return self._known(request) or self._keep(request, self._answers(state, request, now, begun))
        except SQLAlchemyError:
            _log.warning("the answer to %s could not be written down", request.request_id, exc_info=True)
            return _seen(_fallback(state, request, now, begun))

    def _loaded(self, wanted: int | None, old: _State, *, instead: LoadedModel | None) -> LoadedModel | None:
        if wanted is None:
            return None
        for model in (old.champion, old.shadow):
            if model is not None and model.version == wanted:
                return model
        try:
            return models.load(self._runtime, wanted)
        except AtlasError:
            _log.exception("version %d cannot be loaded, and version %s stays in its place", wanted, _version(instead))
            return instead

    def _known(self, request: PredictionRequest) -> Prediction | None:
        """What was already answered to this request."""
        query = select(prediction_outbox.c.row).where(prediction_outbox.c.request_id == request.request_id, ~prediction_outbox.c.shadow)
        with self._runtime.control.connect() as connection:
            row = connection.scalar(query)
        if row is None:
            return None
        record = PredictionRecord.model_validate(row)
        if record.parcel_id != request.parcel_id:
            raise ConflictError(f"{request.request_id} already asked for the parcel {record.parcel_id}")
        return _seen(record)

    def _answers(self, state: _State, request: PredictionRequest, now: Micros, begun: float) -> list[PredictionRecord]:
        """The answer and, if there is a candidate in the shadow, what it would have said."""
        if state.champion is None:
            return [_fallback(state, request, now, begun)]
        try:
            answer = self._scored(state, state.champion, request, now, begun)
        except Exception:
            _log.warning("version %d could not answer %s", state.champion.version, request.request_id, exc_info=True)
            return [_fallback(state, request, now, begun)]
        if state.shadow is None:
            return [answer]
        try:
            return [answer, self._scored(state, state.shadow, request, now, begun, shadow_of=answer.prediction_id)]
        except Exception:
            _log.warning("version %d, in the shadow, could not answer %s", state.shadow.version, request.request_id, exc_info=True)
            return [answer]

    def _scored(
        self, state: _State, loaded: LoadedModel, request: PredictionRequest, now: Micros, begun: float, *, shadow_of: str | None = None
    ) -> PredictionRecord:
        service = loaded.service
        joined = self._runtime.online.join(service, {Entity.HUB: request.hub_id, Entity.COURIER: request.courier_id, Entity.ZONE: request.zone_id})
        block = RequestBlock(np.array([now]), np.array([from_datetime(request.promised_at)]), np.array([request.distance_km]), [request.parcel_type])
        vector = build_matrix(block, joined, service)
        score, cost = float(loaded.model.predict(vector)[0]), state.costs.get(request.parcel_type)
        decision = Decision.KEEP if cost is None else decide(request.parcel_id, score, cost)
        told = {
            "feature_service": service.name,
            "model_version": loaded.version,
            "model_sha256": loaded.sha256,
            "joined_values": {
                view.column(name): _real(value) for view in service.views for name, value in zip(view.features, joined[view.name].values[0], strict=True)
            },
            "joined_event_at": {view.name: _instant(joined[view.name].event_at[0]) for view in service.views},
            "joined_available_at": {view.name: _instant(joined[view.name].available_at[0]) for view in service.views},
            "vector": tuple(_real(value) for value in vector[0]),
            "shadow_of": shadow_of,
        }
        return _record(request, now, begun, "shadow" if shadow_of else "prediction", score, decision, told)

    def _keep(self, request: PredictionRequest, records: list[PredictionRecord]) -> Prediction:
        """All of them enter or none does."""
        at = to_datetime(self._runtime.clock.now())
        lines = [
            {
                "prediction_id": record.prediction_id,
                "request_id": record.request_id,
                "shadow": record.shadow_of is not None,
                "row": record.model_dump(mode="json"),
                "at": at,
            }
            for record in records
        ]
        try:
            with self._runtime.control.begin() as connection:
                connection.execute(insert(prediction_outbox), lines)
        except IntegrityError:  # the same request arrived twice at once, and the other one was first
            known = self._known(request)
            if known is None:
                raise
            return known
        return _seen(records[0])


def _version(model: LoadedModel | None) -> int | None:
    return model and model.version


def _real(value: float) -> float | None:
    return None if np.isnan(value) else float(value)


def _instant(value: Micros) -> Micros | None:
    return None if value == MISSING else int(value)


def _fallback(state: _State, request: PredictionRequest, now: Micros, begun: float) -> PredictionRecord:
    if not state.rates:
        raise ConfigurationError("there is no rate of any hub yet: Gold has to be published first")
    rate = state.rates.get(request.hub_id, sum(state.rates.values()) / len(state.rates))
    nothing: dict[str, object] = {"feature_service": None, "model_version": None, "model_sha256": None, "shadow_of": None, "vector": ()}
    nothing |= {"joined_values": {}, "joined_event_at": {}, "joined_available_at": {}}
    return _record(request, now, begun, "prediction", rate, Decision.FALLBACK, nothing)


def _record(request: PredictionRequest, now: Micros, begun: float, kind: str, score: float, decision: Decision, told: Mapping[str, object]) -> PredictionRecord:
    asked = request.model_dump(include={"request_id", "parcel_id", "hub_id", "courier_id", "zone_id"})
    inputs = {"distance_km": repr(request.distance_km), "parcel_type": request.parcel_type, "promised_at": request.promised_at.isoformat()}
    return PredictionRecord.model_validate(
        {
            **asked,
            **told,
            "prediction_id": natural_event_id("serving", kind, request.request_id, str(now)),
            "requested_at": now,
            "model_name": MODEL,
            "request_inputs": inputs,
            "score": score,
            "decision": decision,
            "latency_ms": (time.perf_counter() - begun) * 1000,
            "service_version": _VERSION,
        }
    )


def _seen(record: PredictionRecord) -> Prediction:
    """What whoever asks gets to see of it."""
    return Prediction(
        prediction_id=record.prediction_id,
        request_id=record.request_id,
        score=record.score,
        decision=record.decision,
        model=record.model_name,
        version=record.model_version,
    )
