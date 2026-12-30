"""Takes the answers of the service from ``control.prediction_outbox`` to ``gold.predictions``, each one once."""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping, Sequence
from typing import Final

import pyarrow as pa
from sqlalchemy import delete, func, select, update

from atlas.core.clock import DAY, to_datetime
from atlas.core.control import decision_costs, hub_rates, prediction_outbox
from atlas.core.errors import ConflictError
from atlas.core.features import FeatureService
from atlas.core.lineage import DatasetRef, control, feature, model, table
from atlas.core.ports import Lease, Numbered
from atlas.core.predictions import PredictionRecord, records_table
from atlas.runtime import Runtime, step

_log = logging.getLogger(__name__)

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
        rows = 0 if last == self._delivered else self._take(last)
        waiting = prediction_outbox.c.batch.is_(None)
        with self._runtime.control.begin() as connection:
            numbered = connection.execute(update(prediction_outbox).where(waiting).values(batch=last + 1)).rowcount
        return rows + (self._take(last + 1) if numbered else 0)

    def _take(self, batch: int) -> int:
        records, refused = self._read(batch)
        with step(self._runtime, "features.predictions", partition=str(batch), inputs=self._origins(records)) as current:
            self._lease.check()
            if refused:
                self._set_aside(refused)
                current.detail["refused"] = len(refused)
            current.rows = 0
            if records and self._runtime.lake.append_once("gold.predictions", records_table(records), Numbered(prediction_outbox.name, batch)):
                current.outputs.append(table("gold.predictions", self._runtime.lake.head("gold.predictions")))
                current.rows = len(records)
            elif records:
                self._confirm(batch, records)
            self._delivered = batch
            self._forget()
            return current.rows

    def _read(self, batch: int) -> tuple[list[PredictionRecord], dict[int, str]]:
        """The answers of a batch, and why each of the others cannot be written.

        They go to the lake together, so one that did not fit would stop all the ones that come after it.
        """
        columns = prediction_outbox.c
        query = select(columns.sequence, columns.row).where(columns.batch == batch, columns.refused.is_(None)).order_by(columns.sequence)
        records: list[PredictionRecord] = []
        refused: dict[int, str] = {}
        with self._runtime.control.connect() as connection:
            for sequence, row in connection.execute(query):
                try:
                    record = PredictionRecord.model_validate(row)
                    records_table([record])
                except (ValueError, ArithmeticError, pa.ArrowException) as error:
                    refused[sequence] = str(error)
                else:
                    records.append(record)
        return records, refused

    def _set_aside(self, refused: Mapping[int, str]) -> None:
        with self._runtime.control.begin() as connection:
            for sequence, reason in refused.items():
                connection.execute(update(prediction_outbox).where(prediction_outbox.c.sequence == sequence).values(refused=reason))
        _log.warning("%d answers do not fit in gold.predictions; they stay in %s with their reason", len(refused), prediction_outbox.fullname)

    def _confirm(self, batch: int, records: Sequence[PredictionRecord]) -> None:
        """The lake already had a batch with this number: this one, if nobody got to know that it had entered, or another one."""
        first, last = (to_datetime(limit(record.requested_at for record in records)).isoformat() for limit in (min, max))
        where = f"requested_at >= '{first}' and requested_at <= '{last}'"
        known = self._runtime.lake.read("gold.predictions", columns=["prediction_id"], where=where)["prediction_id"].to_pylist()
        if lost := {record.prediction_id for record in records} - set(known):
            raise ConflictError(
                f"{len(lost)} of the {len(records)} answers of batch {batch} are not in gold.predictions, which already had a batch with that number. "
                f"{prediction_outbox.fullname} is older than the lake: give its waiting rows a number above "
                f"atlas.last_batch.{prediction_outbox.name}, a property of that table"
            )

    def _origins(self, records: Sequence[PredictionRecord]) -> list[DatasetRef]:
        """What decided these answers."""
        services = self._services()
        names = {record.feature_service for record in records if record.feature_service}
        views = {view.name for name in names & services.keys() for view in services[name].views}
        versions = {(record.model_name, record.model_version) for record in records if record.model_version is not None}
        found = [model(name, version) for name, version in sorted(versions)] + [feature(name) for name in sorted(views)]
        found += [control(decision_costs.name)] if versions else []
        found += [control(hub_rates.name)] if any(record.model_version is None for record in records) else []
        return found

    def _forget(self) -> None:
        """The last batch always stays, because the next number follows from it."""
        columns, old = prediction_outbox.c, to_datetime(self._runtime.clock.now() - KEEP)
        with self._runtime.control.begin() as connection:
            connection.execute(delete(prediction_outbox).where(columns.batch < self._delivered, columns.refused.is_(None), columns.at < old))
