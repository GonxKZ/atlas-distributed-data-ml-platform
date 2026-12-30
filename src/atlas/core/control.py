"""Tables that decide how the platform behaves. They live in the schema ``control`` and enter the backup.

Losing the history of Dagster or the volumes of Flink must not change any of this. SQLite has no schemas, so the
light profile opens the engine with ``schema_translate_map={"control": None}``.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, Final

from sqlalchemy import JSON, BigInteger, Boolean, Column, Date, DateTime, Float, Integer, MetaData, String, Table, Text, TypeDecorator, UniqueConstraint
from sqlalchemy.engine import Dialect


class Instant(TypeDecorator[datetime]):
    """An aware UTC datetime in both databases. SQLite forgets the time zone, so it is put back on the way out."""

    impl = DateTime(timezone=True)
    cache_ok = True

    def process_bind_param(self, value: datetime | None, dialect: Dialect) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None:
            raise ValueError(f"{value.isoformat()} has no time zone")
        return value.astimezone(UTC)

    def process_result_value(self, value: Any | None, dialect: Dialect) -> datetime | None:
        if not isinstance(value, datetime):
            return None
        return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)


_ID: Final = BigInteger().with_variant(Integer, "sqlite")

CONTROL: Final = MetaData(schema="control")

extraction_marks = Table(
    "extraction_marks",
    CONTROL,
    Column("source", String(64), primary_key=True),
    Column("mark", Text, nullable=False),
    Column("updated_at", Instant, nullable=False),
)
"""How far each connector has delivered. It moves after the rows are stored, never before."""

publisher_cursors = Table(
    "publisher_cursors",
    CONTROL,
    Column("feature_view", String(64), primary_key=True),
    Column("source_table", String(128), primary_key=True),
    Column("snapshot_id", BigInteger, nullable=False),
    Column("updated_at", Instant, nullable=False),
)
"""Losing a cursor costs time and nothing else: the publisher reads the whole table again and changes nothing."""

stream_generations = Table(
    "stream_generations",
    CONTROL,
    Column("job", String(64), primary_key=True),
    Column("generation", Integer, primary_key=True),
    Column("actor", String(128), nullable=False),
    Column("reason", Text, nullable=False),
    Column("start_from", Text),
    Column("at", Instant, nullable=False),
)
"""Append only. The launcher refuses to start the stream job if it cannot read it."""

model_events = Table(
    "model_events",
    CONTROL,
    Column("id", _ID, primary_key=True, autoincrement=True),
    Column("model", String(64), nullable=False),
    Column("version", Integer, nullable=False),
    Column("sha256", String(64), nullable=False),
    Column("recipe", String(64), nullable=False),
    Column("event", String(16), nullable=False),
    Column("previous_version", Integer),
    Column("actor", String(128), nullable=False),
    Column("reason", Text, nullable=False),
    Column("gate_report", JSON),
    Column("training_snapshots", JSON),
    Column("feature_service", String(64)),
    Column("git_commit", String(40)),
    Column("at", Instant, nullable=False),
)
"""Append only. Columns match ``atlas.core.models.ModelEvent``."""

prediction_outbox = Table(
    "prediction_outbox",
    CONTROL,
    Column("sequence", _ID, primary_key=True, autoincrement=True),
    Column("prediction_id", String(36), nullable=False, unique=True),
    Column("request_id", String(64), nullable=False),
    Column("shadow", Boolean, nullable=False, default=False),
    Column("batch", BigInteger, index=True),
    Column("row", JSON, nullable=False),
    Column("at", Instant, nullable=False),
    Column("refused", Text),
    UniqueConstraint("request_id", "shadow"),
)
"""Every answer of the last seven days. A repeated request finds its own here.

The publisher gives a number to the rows without a batch and takes that batch to ``gold.predictions`` with
``append_once``. Reading by ``sequence`` would lose rows: two requests can commit in the opposite order. The next number
follows from the rows that are left, so the last batch stays however old it is. ``refused`` says why the lake cannot
admit a row, and that row stays too.
"""

task_runs = Table(
    "task_runs",
    CONTROL,
    Column("id", _ID, primary_key=True, autoincrement=True),
    Column("task", String(128), nullable=False),
    Column("partition", String(32)),
    Column("outcome", String(16), nullable=False),
    Column("rows", BigInteger),
    Column("started_at", Instant, nullable=False),
    Column("finished_at", Instant, nullable=False),
    Column("seconds", Float, nullable=False),
    Column("detail", JSON),
)
"""One line per finished step. Freshness, throughput and duration come from here.

The instants are those of the platform clock, which the light profile simulates; ``seconds`` is time that really passed.
"""

decision_costs = Table(
    "decision_costs",
    CONTROL,
    Column("parcel_type", String(32), primary_key=True),
    Column("late_penalty", Float, nullable=False),
    Column("reassign_cost", Float, nullable=False),
    Column("updated_at", Instant, nullable=False),
)
"""Rates in force, copied from ``silver.rates`` every time that Gold is published. The service keeps them in memory."""

hub_rates = Table(
    "hub_rates",
    CONTROL,
    Column("hub_id", Integer, primary_key=True),
    Column("late_rate", Float, nullable=False),
    Column("updated_at", Instant, nullable=False),
)
"""Share of late parcels of each hub: what the service answers when no model can. Also copied when Gold is published."""

check_results = Table(
    "check_results",
    CONTROL,
    Column("id", _ID, primary_key=True, autoincrement=True),
    Column("check", String(128), nullable=False),
    Column("dimension", String(32), nullable=False),
    Column("dataset", String(128), nullable=False),
    Column("partition", String(32)),
    Column("passed", Boolean, nullable=False),
    Column("blocking", Boolean, nullable=False),
    Column("observed", Float),
    Column("limit", Float),
    Column("detail", Text, nullable=False),
    Column("at", Instant, nullable=False),
)
"""Contracts, data quality and the invariants of the stream. ``dimension`` says what kind of defect it looks for."""

parity_daily = Table(
    "parity_daily",
    CONTROL,
    Column("day", Date, primary_key=True),
    Column("feature_service", String(64), primary_key=True),
    Column("feature", String(128), primary_key=True),
    *(Column(name, BigInteger, nullable=False) for name in ("compared", "equal", "race", "stale_online", "missing_online", "extra_online", "value_differs")),
    Column("at", Instant, nullable=False),
)

drift_daily = Table(
    "drift_daily",
    CONTROL,
    Column("day", Date, primary_key=True),
    Column("feature_service", String(64), primary_key=True),
    Column("feature", String(128), primary_key=True),
    Column("segment", String(32), primary_key=True),
    Column("metric", String(8), primary_key=True),
    Column("distance", Float, nullable=False),
    Column("threshold", Float),
    Column("alarmed", Boolean, nullable=False),
    Column("at", Instant, nullable=False),
)

performance_daily = Table(
    "performance_daily",
    CONTROL,
    Column("day", Date, primary_key=True),
    Column("model", String(64), primary_key=True),
    Column("version", Integer, primary_key=True),
    Column("rows", BigInteger, nullable=False),
    *(Column(name, Float) for name in ("auc", "log_loss", "brier", "calibration_gap", "cost_per_parcel")),
    Column("at", Instant, nullable=False),
)
"""Only predictions whose label is mature. ``day`` is the day of the prediction."""

table_stats = Table(
    "table_stats",
    CONTROL,
    Column("table", String(128), primary_key=True),
    Column("at", Instant, primary_key=True),
    *(Column(name, BigInteger, nullable=False) for name in ("rows", "files", "bytes", "snapshots")),
)

lineage_events = Table(
    "lineage_events",
    CONTROL,
    Column("id", _ID, primary_key=True, autoincrement=True),
    Column("at", Instant, nullable=False),
    Column("job", String(128), nullable=False),
    Column("run_id", String(36), nullable=False),
    Column("event", JSON, nullable=False),
)
"""Append only. ``event`` is an OpenLineage run event, ready for any tool that reads the standard."""

APPEND_ONLY: Final = (stream_generations, model_events, lineage_events)
"""In PostgreSQL the account of the platform can insert and read them, and neither update nor delete."""
