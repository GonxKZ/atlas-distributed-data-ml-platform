"""An installation whose service has everything it needs, except for a model."""

from __future__ import annotations

import pytest

from atlas.core.clock import HOUR, MINUTE, to_datetime
from atlas.core.control import decision_costs, hub_rates, prediction_outbox
from atlas.core.features import PublishedState
from atlas.core.predictions import PredictionRecord, PredictionRequest
from atlas.features.api import views
from atlas.runtime import Runtime
from tests.conftest import MIDNIGHT
from tests.models.conftest import data, installation, template

__all__ = ["data", "installation", "template"]


def request(number: int = 1, **changes: object) -> PredictionRequest:
    fields = {"request_id": f"request {number}", "parcel_id": f"P{number:06}", "hub_id": 1, "courier_id": 1, "zone_id": 1}
    fields |= {"distance_km": 7.4, "parcel_type": "small", "promised_at": to_datetime(MIDNIGHT + 6 * HOUR)}
    return PredictionRequest.model_validate(fields | changes)


def publish_online(runtime: Runtime, *, incidents: float, rate: float, minutes_ago: int = 20) -> None:
    """What the publisher would have left for the hub 1 and the courier 1."""
    happened = runtime.clock.now() - minutes_ago * MINUTE
    for name, values in (("hub_activity_v1", (incidents, 9.0)), ("courier_history_v1", (rate,))):
        runtime.online.write(views()[name], [PublishedState(1, happened, 0, values, happened + 5 * MINUTE)])


def written(runtime: Runtime) -> list[PredictionRecord]:
    with runtime.control.connect() as connection:
        return [PredictionRecord.model_validate(row.row) for row in connection.execute(prediction_outbox.select().order_by(prediction_outbox.c.sequence))]


@pytest.fixture
def ready(installation: Runtime) -> Runtime:
    """The rates and the prices that every publication of Gold copies, and one hub and one courier online."""
    now = to_datetime(installation.clock.now())
    with installation.control.begin() as connection:
        connection.execute(hub_rates.insert(), [{"hub_id": hub, "late_rate": rate, "updated_at": now} for hub, rate in ((1, 0.1), (2, 0.3))])
        connection.execute(decision_costs.insert(), [{"parcel_type": "small", "late_penalty": 10.0, "reassign_cost": 2.0, "updated_at": now}])
    publish_online(installation, incidents=5, rate=0.25)
    return installation
