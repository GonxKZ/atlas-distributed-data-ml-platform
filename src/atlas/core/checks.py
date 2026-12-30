"""Results of the checks on data, wherever they run. Gold does not move while a blocking one is red."""

from __future__ import annotations

from collections.abc import Collection, Iterable
from dataclasses import asdict, dataclass, replace
from enum import StrEnum

from sqlalchemy import Engine, func, insert, select

from atlas.core.clock import Micros, to_datetime
from atlas.core.control import check_results


class Dimension(StrEnum):
    COMPLETENESS = "completeness"
    UNIQUENESS = "uniqueness"
    VALIDITY = "validity"
    CONSISTENCY = "consistency"
    FRESHNESS = "freshness"
    INTEGRITY = "integrity"
    ANOMALY = "anomaly"


@dataclass(frozen=True, slots=True)
class CheckResult:
    check: str
    dimension: Dimension
    dataset: str
    passed: bool
    blocking: bool
    detail: str
    partition: str | None = None
    observed: float | None = None
    limit: float | None = None


def save_checks(control: Engine, results: Iterable[CheckResult], at: Micros) -> None:
    rows = [{**asdict(result), "at": to_datetime(at)} for result in results]
    if rows:
        with control.begin() as connection:
            connection.execute(insert(check_results), rows)


def red_checks(control: Engine, *, apart: Collection[str] = ()) -> tuple[CheckResult, ...]:
    """Blocking checks whose last result is a failure, except for the ones of the datasets ``apart``."""
    last = select(func.max(check_results.c.id)).group_by(check_results.c.check, check_results.c.dataset)
    failed = select(check_results).where(check_results.c.id.in_(last), check_results.c.blocking, ~check_results.c.passed)
    with control.connect() as connection:
        rows = connection.execute(failed.order_by(check_results.c.id)).mappings().all()
    results = (CheckResult(**{name: row[name] for name in CheckResult.__slots__}) for row in rows if row["dataset"] not in apart)
    return tuple(replace(result, dimension=Dimension(result.dimension)) for result in results)
