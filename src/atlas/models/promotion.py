"""Who enters the service, and how to go back. Every order leaves its line in the ledger, with who gave it and why."""

from __future__ import annotations

import logging
from collections.abc import Iterable
from typing import Final

import numpy as np
import pyarrow as pa

from atlas.core.checks import red_checks
from atlas.core.errors import ConflictError, RefusedError
from atlas.core.features import FeatureService
from atlas.core.models import ModelEvent, ModelEventKind
from atlas.features.api import services
from atlas.models.ledger import Ledger, last
from atlas.models.registry import Registry
from atlas.runtime import Runtime

LOCK: Final = "models"
_JUDGED: Final = {ModelEventKind.VALIDATED, ModelEventKind.REJECTED}
_log = logging.getLogger(__name__)


def approve(runtime: Runtime, version: int, actor: str, reason: str) -> None:
    ledger = Ledger(runtime)
    registered, judged = ledger.registered(version), last(ledger.events(), version, _JUDGED)
    if judged is None or judged.event is ModelEventKind.REJECTED or judged.sha256 != registered.sha256:
        raise RefusedError(f"version {version} has not passed the gates")
    ledger.add(version, ModelEventKind.APPROVED, actor=actor, reason=reason, gate_report=judged.gate_report)


def promote(runtime: Runtime, version: int, expect: int | None, actor: str, reason: str) -> None:
    with runtime.locks.hold(LOCK, wait=True):
        ledger = Ledger(runtime)
        serving, registered = ledger.champion(), ledger.registered(version)
        if serving != expect:
            raise ConflictError(f"version {serving} is in service, and not version {expect}: look at it again and decide")
        approval = _approval(ledger, version)
        if approval is None or approval.sha256 != registered.sha256:
            raise RefusedError(f"version {version} is not approved")
        if approval.gate_report is None or approval.gate_report.compared_with != serving:
            raise RefusedError(f"version {version} was not compared with version {serving}, which is now in service: evaluate it again")
        if serving is not None:
            _refuse_if_stopped(runtime, registered)
        ledger.add(version, ModelEventKind.PROMOTED, actor=actor, reason=reason, previous_version=serving)
        _point(runtime)


def rollback(runtime: Runtime, actor: str, reason: str, force: bool) -> int:
    """Back to the version that served before this one. Repeating the order goes further back.

    A version that was left this way was failing, so it does not serve again until somebody promotes it.
    """
    with runtime.locks.hold(LOCK, wait=True):
        ledger = Ledger(runtime)
        line = _line(ledger.events())
        if len(line) < 2:
            raise RefusedError("there is no earlier version to go back to")
        target, serving = line[-2:]
        if not force:
            red = red_checks(runtime.control)
            if red:
                raise RefusedError(
                    f"an older model does not repair the data, and {red[0].check} of {red[0].dataset} is failing: use force if you still want it"
                )
            _refuse_if_stopped(runtime, ledger.registered(target))
        ledger.add(target, ModelEventKind.ROLLED_BACK, actor=actor, reason=reason, previous_version=serving)
        _point(runtime)
        return target


def sync(runtime: Runtime) -> bool:
    serving, registry = Ledger(runtime).champion(), Registry(runtime)
    if serving is None or registry.alias() == serving:
        return False
    registry.point(serving)
    return True


def _line(events: Iterable[ModelEvent]) -> list[int]:
    """The versions that can serve, in the order in which they last entered. The one in service is the last of them."""
    line: list[int] = []
    for event in events:
        if event.event is ModelEventKind.PROMOTED:
            line = [*(version for version in line if version != event.version), event.version]
        elif event.event is ModelEventKind.ROLLED_BACK:
            line = [version for version in line if version != event.previous_version]
    return line


def _approval(ledger: Ledger, version: int) -> ModelEvent | None:
    """The approval that is still worth: nobody has judged the version again after it."""
    found = last(ledger.events(), version, {*_JUDGED, ModelEventKind.APPROVED})
    return found if found is not None and found.event is ModelEventKind.APPROVED else None


def _refuse_if_stopped(runtime: Runtime, version: ModelEvent) -> None:
    """A model that asks for a view that nobody publishes any more would answer with holes in it."""
    service: FeatureService | None = services().get(version.feature_service or "")
    if service is None:
        raise RefusedError(f"version {version.version} asks for {version.feature_service}, which no longer exists")
    names = runtime.lake.names()
    for view in service.views:
        stamps = runtime.lake.read(view.log, columns=["available_at"])["available_at"].cast(pa.int64()).to_numpy() if view.log in names else np.array([])
        if len(stamps) == 0 or runtime.clock.now() - stamps.max() > view.ttl:
            raise RefusedError(f"version {version.version} needs {view.name}, and nobody is publishing it")


def _point(runtime: Runtime) -> None:
    """The line is already written, and that is what counts. If the alias does not follow, ``sync`` will move it."""
    try:
        sync(runtime)
    except Exception:
        _log.warning("the alias of MLflow could not be moved: run sync", exc_info=True)
