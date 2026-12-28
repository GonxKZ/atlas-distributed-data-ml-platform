"""Takes the answers of the service from ``control.prediction_outbox`` to ``gold.predictions``, each one once."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import Final

from sqlalchemy import delete, func, select, update

from atlas.core.clock import DAY, to_datetime
from atlas.core.control import decision_costs, hub_rates, prediction_outbox
from atlas.core.features import FeatureService
from atlas.core.lineage import DatasetRef, control, feature, model, table
from atlas.core.ports import Lease, Numbered
from atlas.core.predictions import PredictionRecord, records_table
from atlas.runtime import Runtime, step

KEEP: Final = 7 * DAY
"""How long an answer waits for somebody to repeat its request."""


class Outbox:
    """Numbers the rows without a batch, takes that batch to the lake, and only then numbers another one.

    Reading by order of arrival would lose rows: two answers can confirm in the opposite order to their numbers.
    """

    def __init__(self, runtime: Runtime, lease: Lease, services: Callable[[], Mapping[str, FeatureService]]) -> None:
        self._runtime, self._lease, self._services = runtime, lease, services
        self._delivered = 0
        """Last batch that this process has seen in the lake. Another process may have died with one halfway."""

    def deliver(self) -> int:
        with self._runtime.control.connect() as connection:
            last = connection.scalar(select(func.max(prediction_outbox.c.batch))) or 0
        rows = self._take(last) if last > self._delivered else 0
        waiting = prediction_outbox.c.batch.is_(None)
        with self._runtime.control.begin() as connection:
            numbered = connection.execute(update(prediction_outbox).where(waiting).values(batch=last + 1)).rowcount
        return rows + (self._take(last + 1) if numbered else 0)

    def _take(self, batch: int) -> int:
        with self._runtime.control.connect() as connection:
            query = select(prediction_outbox.c.row).where(prediction_outbox.c.batch == batch).order_by(prediction_outbox.c.sequence)
            records = [PredictionRecord.model_validate(row) for row in connection.scalars(query)]
        with step(self._runtime, "features.predictions", partition=str(batch), inputs=self._origins(records)) as current:
            self._lease.check()
            entered = self._runtime.lake.append_once("gold.predictions", records_table(records), Numbered(prediction_outbox.name, batch))
            current.rows = len(records) if entered else 0
            if entered:
                current.outputs.append(table("gold.predictions", self._runtime.lake.head("gold.predictions")))
            self._delivered = batch
            self._forget()
            return current.rows

    def _origins(self, records: Sequence[PredictionRecord]) -> list[DatasetRef]:
        """What decided these answers."""
        services = self._services()
        names = {record.feature_service for record in records if record.feature_service}
        views = {view.name for name in names for view in services[name].views}
        versions = {(record.model_name, record.model_version) for record in records if record.model_version is not None}
        found = [model(name, version) for name, version in sorted(versions)] + [feature(name) for name in sorted(views)]
        found += [control(decision_costs.name)] if versions else []
        found += [control(hub_rates.name)] if any(record.model_version is None for record in records) else []
        return found

    def _forget(self) -> None:
        old = to_datetime(self._runtime.clock.now() - KEEP)
        with self._runtime.control.begin() as connection:
            connection.execute(delete(prediction_outbox).where(prediction_outbox.c.batch <= self._delivered, prediction_outbox.c.at < old))
