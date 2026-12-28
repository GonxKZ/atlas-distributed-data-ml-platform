"""What happened in a hub during the last hour, as the stream counts it."""

from atlas.core.clock import HOUR
from atlas.core.features import Entity, FeatureView, Reads

HUB_ACTIVITY = FeatureView(
    name="hub_activity_v1",
    entity=Entity.HUB,
    features=("incidents", "loaded"),
    ttl=2 * HOUR,
    source="gold.windows_live",
    reads=Reads.APPENDS,
    event_at="window_end",
    revision="events",
)
