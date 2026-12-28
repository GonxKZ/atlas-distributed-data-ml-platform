"""Results of the checks on data, wherever they run. Gold does not move while a blocking one is red."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import asdict, dataclass
from enum import StrEnum

from sqlalchemy import Engine, insert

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
