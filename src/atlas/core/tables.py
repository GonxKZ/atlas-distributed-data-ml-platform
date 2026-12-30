"""Every lake table that crosses a module boundary: columns, key, partition, retention and its only writer.

Each writer creates its own tables with ``Lake.ensure``; dbt creates the ones in ``BUILT_TABLES``. The policy of a table
travels in its properties, so maintenance needs no list of modules and a lost catalog can be rebuilt from the files.
Tables with a day partition are cut by the UTC day of that column.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Final

import pyarrow as pa

INSTANT: Final = pa.timestamp("us", tz="UTC")


@dataclass(frozen=True, slots=True)
class TableSpec:
    name: str
    """``namespace.table``. It is also stored as the property ``atlas.name``, which survives losing the catalog."""
    schema: pa.Schema
    key: tuple[str, ...]
    writer: str
    """The only component that writes the table."""
    day: str | None = None
    keep_days: int | None = None
    """Whole days of rows that stay. None keeps them all."""
    snapshot_days: int = 7
    sort: tuple[str, ...] = ()
    """Order of the rows inside a file once it is compacted. Empty means the key."""

    @property
    def order(self) -> tuple[str, ...]:
        """Sort order of the table. ``Lake.ensure`` and the dbt models declare it; ``optimize`` in Trino follows it."""
        return self.sort or self.key

    @property
    def properties(self) -> dict[str, str]:
        """What ``Lake.ensure`` and the dbt models store in the table."""
        policy = {"atlas.name": self.name, "atlas.writer": self.writer, "atlas.snapshot-days": str(self.snapshot_days)}
        if self.day is not None:
            policy["atlas.day"] = self.day
        if self.keep_days is not None:
            policy["atlas.keep-days"] = str(self.keep_days)
        return policy


@dataclass(frozen=True, slots=True)
class Policy:
    """How long a table keeps its rows and its versions, read back from its properties."""

    name: str
    writer: str
    day: str | None
    keep_days: int | None
    snapshot_days: int


def policy_of(properties: Mapping[str, str]) -> Policy | None:
    """None for a table that Atlas did not create: maintenance leaves it alone and says so."""
    if "atlas.name" not in properties:
        return None
    keep = properties.get("atlas.keep-days")
    return Policy(
        properties["atlas.name"],
        properties["atlas.writer"],
        properties.get("atlas.day"),
        None if keep is None else int(keep),
        int(properties["atlas.snapshot-days"]),
    )


def columns(*fields: tuple[str, pa.DataType] | tuple[str, pa.DataType, bool]) -> pa.Schema:
    """Schema from ``(name, type)`` or ``(name, type, nullable)``. Columns are required unless they say otherwise."""
    return pa.schema([pa.field(field[0], field[1], nullable=field[2] if len(field) == 3 else False) for field in fields])


def landing(source: str, fields: Iterable[pa.Field], *, keep_days: int = 30) -> TableSpec:
    """Bronze table of a batch source: its columns as they came, plus where each row came from."""
    own = columns(("_batch_id", pa.string()), ("_row", pa.int64()), ("_loaded_at", INSTANT))
    return TableSpec(f"bronze.{source}", pa.schema([*fields, *own]), ("_batch_id", "_row"), "ingestion", "_loaded_at", keep_days)


def feature_log(view: str, features: Iterable[str]) -> TableSpec:
    """Append-only history of what was visible online. Training reads it; the publisher is its only writer."""
    values = [(name, pa.float64(), True) for name in features]
    schema = columns(("key", pa.int64()), ("event_at", INSTANT), ("revision", pa.int64()), ("available_at", INSTANT), *values)
    return TableSpec(f"gold.{view}_log", schema, ("key", "available_at"), "publisher", "available_at", None, 1)


def feature_history(view: str, features: Iterable[str]) -> TableSpec:
    """What would have been visible before the platform existed. The stamps are an estimate, so it is kept apart."""
    log = feature_log(view, features)
    return TableSpec(f"gold.{view}_history", log.schema, log.key, "features", log.day)


_POSITION = (("topic", pa.string()), ("partition", pa.int32()), ("offset", pa.int64()), ("kafka_time", INSTANT))
_SCAN = (
    ("event_id", pa.string()),
    ("event_type", pa.string()),
    ("event_time", INSTANT),
    ("hub_id", pa.int32()),
    ("scanner_id", pa.string()),
    ("courier_id", pa.int32(), True),
    ("parcel_id", pa.string(), True),
)
_WINDOW = (
    ("hub_id", pa.int32()),
    ("window_start", INSTANT),
    ("window_end", INSTANT),
    ("events", pa.int64()),
    ("incidents", pa.int64()),
    ("loaded", pa.int64()),
)

STREAM_TABLES: Final = (
    TableSpec(
        "bronze.events",
        columns(
            *_POSITION,
            ("key", pa.binary(), True),
            ("headers", pa.map_(pa.string(), pa.binary()), True),
            ("schema_fingerprint", pa.int64(), True),
            ("event_id", pa.string(), True),
            ("event_type", pa.string(), True),
            ("event_time", INSTANT, True),
            ("payload", pa.binary(), True),
        ),
        ("topic", "partition", "offset"),
        "stream-job",
        "kafka_time",
        30,
        1,
    ),
    TableSpec(
        "bronze.rejected",
        columns(
            *_POSITION,
            ("error_code", pa.string()),
            ("error_detail", pa.string()),
            ("schema_fingerprint", pa.int64(), True),
            ("decoder_version", pa.string()),
        ),
        ("topic", "partition", "offset"),
        "stream-job",
        "kafka_time",
        30,
        1,
    ),
    TableSpec("staging.parcel_scans", columns(*_SCAN, *_POSITION), ("event_id",), "stream-job", "kafka_time", 30, 1),
    TableSpec("silver.late", columns(*_SCAN, *_POSITION), ("event_id",), "stream-job", "kafka_time", 30, 1),
    TableSpec("gold.windows_live", columns(*_WINDOW), ("hub_id", "window_end"), "stream-job", "window_end", 30, 1),
)
"""Written together by the stream job, from the same checkpoint. A rollback moves the five of them at once."""

OTHER_TABLES: Final = (
    TableSpec(
        "bronze.replays",
        columns(
            ("topic", pa.string()),
            ("partition", pa.int32()),
            ("offset", pa.int64()),
            ("fix_name", pa.string()),
            ("fix_version", pa.int32()),
            ("action", pa.string()),
            ("new_offset", pa.int64(), True),
            ("at", INSTANT),
        ),
        ("topic", "partition", "offset", "fix_name", "fix_version", "action"),
        "replay",
    ),
    TableSpec(
        "bronze.batch_rejected",
        columns(
            ("source", pa.string()),
            ("_batch_id", pa.string()),
            ("_row", pa.int64()),
            ("error_code", pa.string()),
            ("error_detail", pa.string()),
            ("payload", pa.string()),
            ("_loaded_at", INSTANT),
        ),
        ("_batch_id", "_row"),
        "ingestion",
        "_loaded_at",
        30,
    ),
    TableSpec(
        "gold.hub_weather",
        columns(("hub_id", pa.int32()), ("event_at", INSTANT), ("revision", pa.int64()), ("rain_mm_3h", pa.float64())),
        ("hub_id", "event_at", "revision"),
        "publisher",
        "event_at",
        30,
        1,
    ),
    TableSpec(
        "gold.predictions",
        columns(
            ("prediction_id", pa.string()),
            ("request_id", pa.string()),
            ("parcel_id", pa.string()),
            ("hub_id", pa.int32()),
            ("courier_id", pa.int32()),
            ("zone_id", pa.int32()),
            ("requested_at", INSTANT),
            ("feature_service", pa.string(), True),
            ("model_name", pa.string()),
            ("model_version", pa.int32(), True),
            ("model_sha256", pa.string(), True),
            ("request_inputs", pa.map_(pa.string(), pa.string())),
            ("joined_values", pa.map_(pa.string(), pa.float64())),
            ("joined_event_at", pa.map_(pa.string(), INSTANT)),
            ("joined_available_at", pa.map_(pa.string(), INSTANT)),
            ("vector", pa.list_(pa.float64())),
            ("score", pa.float64()),
            ("decision", pa.string()),
            ("shadow_of", pa.string(), True),
            ("latency_ms", pa.float64()),
            ("service_version", pa.string()),
        ),
        ("prediction_id",),
        "publisher",
        "requested_at",
        None,
        1,
    ),
    TableSpec(
        "gold.feature_histograms_daily",
        columns(
            ("day", pa.date32()),
            ("feature_service", pa.string()),
            ("feature", pa.string()),
            ("segment", pa.string()),
            ("edges_version", pa.int32()),
            ("bin", pa.int16()),
            ("rows", pa.int64()),
        ),
        ("day", "feature_service", "feature", "segment", "edges_version", "bin"),
        "monitoring",
    ),
)


def _built(
    name: str,
    key: tuple[str, ...],
    *fields: tuple[str, pa.DataType] | tuple[str, pa.DataType, bool],
    day: str | None = None,
    keep_days: int | None = None,
    sort: tuple[str, ...] = (),
) -> TableSpec:
    return TableSpec(name, columns(*fields), key, "dbt", day, keep_days, sort=sort)


_TEXT, _INT, _BIG, _REAL, _YES = pa.string(), pa.int32(), pa.int64(), pa.float64(), pa.bool_()

BUILT_TABLES: Final = (
    _built(
        "silver.parcel_scans",
        ("event_id",),
        ("event_id", _TEXT),
        ("event_type", _TEXT),
        ("event_time", INSTANT),
        ("hub_id", _INT),
        ("scanner_id", _TEXT),
        ("courier_id", _INT, True),
        ("parcel_id", _TEXT, True),
        ("kafka_time", INSTANT),
        ("origin", _TEXT),
        day="event_time",
        keep_days=180,
        sort=("hub_id", "event_time"),
    ),
    _built(
        "silver.orders",
        ("parcel_id", "updated_at"),
        ("parcel_id", _TEXT),
        ("hub_id", _INT),
        ("courier_id", _INT),
        ("zone_id", _INT),
        ("parcel_type", _TEXT),
        ("distance_km", _REAL),
        ("promised_at", INSTANT),
        ("created_at", INSTANT),
        ("updated_at", INSTANT),
        ("is_current", _YES),
        day="created_at",
        keep_days=180,
    ),
    _built("silver.hubs", ("hub_id",), ("hub_id", _INT), ("name", _TEXT), ("city", _TEXT), ("latitude", _REAL), ("longitude", _REAL)),
    _built(
        "silver.couriers",
        ("courier_id", "valid_from"),
        ("courier_id", _INT),
        ("hub_id", _INT),
        ("valid_from", INSTANT),
        ("valid_to", INSTANT, True),
        ("is_current", _YES),
    ),
    _built(
        "silver.rates",
        ("parcel_type", "valid_from"),
        ("parcel_type", _TEXT),
        ("valid_from", pa.date32()),
        ("delivery_price", _REAL),
        ("late_penalty", _REAL),
        ("reassign_cost", _REAL),
    ),
    _built("silver.holidays", ("day", "scope"), ("day", pa.date32()), ("name", _TEXT), ("scope", _TEXT)),
    _built(
        "silver.parcel_types",
        ("parcel_type",),
        ("parcel_type", _TEXT),
        ("max_weight_kg", _REAL),
        ("fragile", _YES),
        ("length_cm", _REAL),
        ("width_cm", _REAL),
        ("height_cm", _REAL),
    ),
    _built(
        "silver.weather_hours",
        ("hub_id", "hour_start", "revision"),
        ("hub_id", _INT),
        ("hour_start", INSTANT),
        ("rain_mm", _REAL),
        ("status", _TEXT),
        ("revision", _INT),
        ("available_at", INSTANT),
        day="hour_start",
        keep_days=180,
    ),
    _built(
        "silver.deliveries",
        ("parcel_id",),
        ("parcel_id", _TEXT),
        ("hub_id", _INT),
        ("courier_id", _INT),
        ("zone_id", _INT),
        ("loaded_at", INSTANT),
        ("promised_at", INSTANT),
        ("delivered_at", INSTANT, True),
        ("is_late", _YES, True),
        ("known_at", INSTANT, True),
        day="loaded_at",
        keep_days=180,
    ),
    _built("gold.windows", ("hub_id", "window_end"), *_WINDOW, day="window_end"),
    _built(
        "gold.courier_daily",
        ("courier_id", "event_at"),
        ("courier_id", _INT),
        ("event_at", INSTANT),
        ("late_rate_28d", _REAL, True),
        ("deliveries_28d", _BIG),
        day="event_at",
    ),
    _built(
        "gold.zone_daily",
        ("zone_id", "event_at"),
        ("zone_id", _INT),
        ("event_at", INSTANT),
        ("late_rate_28d", _REAL, True),
        ("median_minutes_28d", _REAL, True),
        ("deliveries_28d", _BIG),
        day="event_at",
    ),
    _built(
        "gold.hub_daily",
        ("day", "hub_id"),
        ("day", pa.date32()),
        ("hub_id", _INT),
        ("parcels", _BIG),
        ("late", _BIG),
        ("incidents", _BIG),
        ("volume_m3", _REAL),
        ("rain_mm", _REAL),
        ("is_holiday", _YES),
        ("revenue", _REAL),
        ("late_cost", _REAL),
    ),
    _built(
        "gold.prediction_requests",
        ("request_id",),
        ("request_id", _TEXT),
        ("parcel_id", _TEXT),
        ("hub_id", _INT),
        ("courier_id", _INT),
        ("zone_id", _INT),
        ("requested_at", INSTANT),
        ("promised_at", INSTANT),
        ("distance_km", _REAL),
        ("parcel_type", _TEXT),
        ("decision", _TEXT, True),
        day="requested_at",
    ),
    _built("gold.labels", ("parcel_id",), ("parcel_id", _TEXT), ("is_late", _YES), ("weight", _REAL), ("closed_at", INSTANT), day="closed_at"),
)
"""What dbt builds and other modules read. ``gold.training_set`` and ``gold.<view>_states`` follow from the feature views."""


def training_table(views: Mapping[str, Iterable[str]]) -> TableSpec:
    """Schema of ``gold.training_set`` for a set of views and their features."""
    requests = next(spec for spec in BUILT_TABLES if spec.name == "gold.prediction_requests")
    joined = [
        field
        for view, features in views.items()
        for field in (
            pa.field(f"{view}__event_at", INSTANT),
            pa.field(f"{view}__available_at", INSTANT),
            *(pa.field(f"{view}__{feature}", pa.float64()) for feature in features),
        )
    ]
    outcome = columns(("is_late", _YES), ("weight", _REAL), ("closed_at", INSTANT))
    return TableSpec("gold.training_set", pa.schema([*requests.schema, *outcome, *joined]), ("request_id",), "dbt", "requested_at")
