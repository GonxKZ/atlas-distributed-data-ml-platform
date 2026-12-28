"""What the transformations offer. See ``atlas.modules.Transforms``.

Only the light profile has them for now, with the tables that the light run needs.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date
from pathlib import Path
from uuid import uuid4

from sqlalchemy import delete, func, insert, select

import atlas.lake.api as lake_api
from atlas.core.checks import save_checks
from atlas.core.clock import DAY, midnight, to_datetime, utc_day
from atlas.core.control import check_results, decision_costs, hub_rates
from atlas.core.errors import ConfigurationError, RefusedError
from atlas.core.lineage import control, lineage_run, table
from atlas.core.predictions import HOLDOUT_SHARE
from atlas.core.settings import Profile
from atlas.core.sql import over
from atlas.core.tables import BUILT_TABLES, TableSpec, feature_log, training_table
from atlas.modules import Stage, TransformReport
from atlas.runtime import Runtime, step
from atlas.transforms import light, project

_SPECS = {spec.name: spec for spec in BUILT_TABLES}
_STATE = ("key", "event_at", "revision", "available_at")
_FOR_THE_SERVICE = ("silver.rates", "gold.labels", "silver.deliveries")


def transform(runtime: Runtime, stage: Stage, day: date) -> TransformReport:
    folder = _workshop(runtime)
    with step(runtime, f"transforms.{stage}", partition=str(day)) as current:
        versions = light.load(runtime.paths, runtime.lake, project.outside(stage, folder))
        current.inputs += [table(name, version) for name, version in versions.items()]
        until = to_datetime(midnight(day) + DAY).isoformat(sep=" ")
        variables = {"until": until, "holdout_share": HOLDOUT_SHARE, "database": str(folder / light.DATABASE)}
        run = project.build(stage, folder, variables, str(day))
        save_checks(runtime.control, run.checks, runtime.clock.now())
        if len(run.models) == len(project.built(stage, folder)):  # a red check leaves the tables that depend on it as they were
            light.finished(runtime.paths, stage, day)
        for model in run.models:
            reads = [table(name, versions.get(name)) for name in model.reads]
            with lineage_run(runtime.lineage, runtime.clock, f"dbt.{model.name}", inputs=reads, outputs=[table(model.name)]):
                """dbt has already done it. The event says which tables made which."""
        return TransformReport(stage, day, tuple(model.name for model in run.models), run.checks)


def publish_gold(runtime: Runtime, stage: Stage, day: date) -> Mapping[str, int]:
    """A red check of the training tables does not stop the facts of the night: they are built and published apart."""
    folder = _workshop(runtime)
    with step(runtime, f"transforms.publish.{stage}", partition=str(day)) as current:
        tables = project.built(stage, folder)
        _refuse_if_red(runtime, apart=project.built(Stage.TRAINING, folder) if stage is Stage.FACTS else ())
        current.rows = 0
        for name, rows in light.collect(runtime.paths, stage, day, tables).items():
            spec = _spec(name, rows.schema.names)
            runtime.lake.ensure(spec)
            runtime.lake.replace(name, rows.select(spec.schema.names).cast(spec.schema))
            current.rows += rows.num_rows
        published = lake_api.publish(runtime, tables, f"{stage}-{day}-{uuid4().hex[:8]}")
        if stage is Stage.FACTS:
            _tell_the_service(runtime, day)
            current.inputs += [table(name, published[name]) for name in _FOR_THE_SERVICE]
            current.outputs += [control(decision_costs.name), control(hub_rates.name)]
        return published


def _workshop(runtime: Runtime) -> Path:
    if runtime.profile is Profile.FULL:
        raise ConfigurationError("the full profile has no transformations yet")
    return light.folder(runtime.paths)


def _refuse_if_red(runtime: Runtime, apart: Sequence[str]) -> None:
    last = select(func.max(check_results.c.id)).group_by(check_results.c.check, check_results.c.dataset)
    red = select(check_results).where(check_results.c.id.in_(last), check_results.c.blocking, ~check_results.c.passed)
    with runtime.control.connect() as connection:
        found = connection.execute(red.where(check_results.c.dataset.not_in(apart))).all()
    if found:
        raise RefusedError("nothing is published, because of " + "; ".join(f"{row.check} in {row.dataset}: {row.detail}" for row in found))


def _spec(name: str, names: Sequence[str]) -> TableSpec:
    """The tables of the views follow from their columns, which are called ``<view>__<feature>`` in the training set."""
    if name in _SPECS:
        return _SPECS[name]
    if name.endswith("_states"):
        log = feature_log(name.removeprefix("gold.").removesuffix("_states"), [column for column in names if column not in _STATE])
        return TableSpec(name, log.schema, log.key, "dbt", log.day)
    views: dict[str, list[str]] = {}
    for view, _, feature in (column.partition("__") for column in names if "__" in column):
        views.setdefault(view, []).extend([] if feature in _STATE else [feature])
    return training_table(views)


def _tell_the_service(runtime: Runtime, day: date) -> None:
    """Copy the prices in force and the rate of each hub to ``control``, which the service reads without the lake."""
    now, tomorrow = runtime.clock.now(), utc_day(midnight(day) + DAY)
    rows = {name.partition(".")[2]: runtime.lake.read(name, at=lake_api.PUBLISHED) for name in _FOR_THE_SERVICE}
    with over(**rows) as sql:
        costs = sql.execute(
            "select parcel_type, max_by(late_penalty, valid_from), max_by(reassign_cost, valid_from) from rates where valid_from <= ? group by parcel_type",
            [tomorrow],
        ).fetchall()
        rates = sql.execute(
            "select hub_id, sum(case when labels.is_late then weight else 0 end) / sum(weight)"
            " from labels join deliveries using (parcel_id) group by hub_id having sum(weight) > 0"
        ).fetchall()
    lines = {
        decision_costs: [{"parcel_type": kind, "late_penalty": late, "reassign_cost": cost} for kind, late, cost in costs],
        hub_rates: [{"hub_id": hub, "late_rate": rate} for hub, rate in rates],
    }
    with runtime.control.begin() as connection:
        for target, rows in lines.items():
            connection.execute(delete(target))
            if rows:
                connection.execute(insert(target), [{**row, "updated_at": to_datetime(now)} for row in rows])
