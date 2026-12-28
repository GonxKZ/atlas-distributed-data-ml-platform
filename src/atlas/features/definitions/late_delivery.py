"""What the models of late deliveries receive."""

from atlas.core.features import FeatureService
from atlas.features.definitions.courier_history import COURIER_HISTORY
from atlas.features.definitions.hub_activity import HUB_ACTIVITY

LATE_DELIVERY = FeatureService(
    name="late_delivery_v1",
    request=("distance_km", "local_hour", "weekday", "hours_to_promise", "parcel_type"),
    views=(HUB_ACTIVITY, COURIER_HISTORY),
)
