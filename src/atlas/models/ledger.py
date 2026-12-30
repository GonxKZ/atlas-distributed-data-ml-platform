"""What has happened to each version, in order. It lives in ``control.model_events``, where nothing changes afterwards.

Which version serves is the one of the last promotion or of the last step back, and nobody else has a say in it: the alias
of MLflow is a copy for whoever opens its page.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Final

from sqlalchemy import insert, select

from atlas.core.clock import to_datetime
from atlas.core.control import model_events
from atlas.core.errors import ConfigurationError
from atlas.core.models import MODEL, Candidate, GateReport, ModelEvent, ModelEventKind
from atlas.runtime import Runtime

_SERVES: Final = {ModelEventKind.PROMOTED, ModelEventKind.ROLLED_BACK}
_LEAVES_THE_SHADOW: Final = {*_SERVES, ModelEventKind.REJECTED, ModelEventKind.RETIRED}


class Ledger:
    def __init__(self, runtime: Runtime) -> None:
        self._runtime = runtime

    def events(self) -> tuple[ModelEvent, ...]:
        with self._runtime.control.connect() as connection:
            rows = connection.execute(select(model_events).where(model_events.c.model == MODEL).order_by(model_events.c.id)).mappings().all()
        return tuple(ModelEvent.model_validate({name: row[name] for name in ModelEvent.model_fields}) for row in rows)

    def register(self, version: int, candidate: Candidate, actor: str) -> None:
        self._write(
            ModelEvent(
                model=MODEL,
                version=version,
                sha256=candidate.sha256,
                recipe=candidate.recipe,
                event=ModelEventKind.REGISTERED,
                actor=actor,
                reason=f"trained with {candidate.recipe}",
                training_snapshots=candidate.training_snapshots,
                feature_service=candidate.service,
                git_commit=candidate.git_commit[:40],
                at=to_datetime(self._runtime.clock.now()),
            )
        )

    def add(
        self,
        version: int,
        event: ModelEventKind,
        *,
        actor: str,
        reason: str,
        previous_version: int | None = None,
        gate_report: GateReport | None = None,
    ) -> None:
        """Write another line about a version that is already registered."""
        changes = {"event": event, "actor": actor, "reason": reason, "previous_version": previous_version, "gate_report": gate_report}
        self._write(self.registered(version).model_copy(update={**changes, "at": to_datetime(self._runtime.clock.now())}))

    def registered(self, version: int) -> ModelEvent:
        found = last(self.events(), version, {ModelEventKind.REGISTERED})
        if found is None:
            raise ConfigurationError(f"{MODEL} has no version {version}")
        return found

    def champion(self) -> int | None:
        found = last(self.events(), None, _SERVES)
        return found and found.version

    def shadow(self) -> int | None:
        """The last version that started to score apart, if nothing has been decided about it since then."""
        decided = set[int]()
        for event in reversed(self.events()):
            if event.event is ModelEventKind.SHADOWED:
                return None if event.version in decided else event.version
            if event.event in _LEAVES_THE_SHADOW:
                decided.add(event.version)
        return None

    def _write(self, event: ModelEvent) -> None:
        with self._runtime.control.begin() as connection:
            connection.execute(insert(model_events), [event.model_dump(mode="json") | {"at": event.at}])


def last(events: Sequence[ModelEvent], version: int | None, kinds: set[ModelEventKind]) -> ModelEvent | None:
    """The last event of one of those kinds, of any version if none is given."""
    return next((event for event in reversed(events) if event.event in kinds and version in {None, event.version}), None)
