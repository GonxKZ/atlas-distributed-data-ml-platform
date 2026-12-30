"""How often a courier has been late, from the labels that were closed when the day began."""

from atlas.core.clock import HOUR
from atlas.core.features import Entity, FeatureView, Reads

COURIER_HISTORY = FeatureView(
    name="courier_history_v1",
    entity=Entity.COURIER,
    features=("late_rate_28d",),
    ttl=48 * HOUR,
    source="gold.courier_daily",
    reads=Reads.PUBLISHED,
    event_at="event_at",
)
