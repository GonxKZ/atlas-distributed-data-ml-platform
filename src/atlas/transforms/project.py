"""Calls dbt inside this process and translates what it answers. The only file that knows the library."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any

from atlas.core.checks import CheckResult, Dimension
from atlas.core.errors import AtlasError
from atlas.core.settings import asset

_DIMENSIONS = {"not_null": Dimension.COMPLETENESS, "unique": Dimension.UNIQUENESS, "accepted_values": Dimension.VALIDITY, "relationships": Dimension.INTEGRITY}
"""Of the tests that come with dbt. The others say it in their ``meta``."""


@dataclass(frozen=True, slots=True)
class DbtModel:
    name: str
    """``schema.name``, as in the lake."""
    reads: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class DbtRun:
    models: tuple[DbtModel, ...]
    """The ones that were built, in the order in which they finished: each one comes after those that it reads."""
    checks: tuple[CheckResult, ...]


@lru_cache(maxsize=4)
def _manifest(folder: Path) -> Any:
    """The project as dbt understands it. Reading it takes longer than running it, and it does not change during a process."""
    return _invoke(folder, ["parse"], {}).result


def _invoke(folder: Path, order: Sequence[str], variables: Mapping[str, object], manifest: Any = None) -> Any:
    from dbt.cli.main import dbtRunner

    project = str(asset("transform"))
    places = ["--project-dir", project, "--profiles-dir", project, "--target-path", str(folder / "target"), "--log-path", str(folder / "logs")]
    answer: Any = dbtRunner(manifest=manifest).invoke(["--quiet", *order, *places, "--vars", json.dumps(variables)])  # pyright: ignore[reportUnknownMemberType]
    if answer.exception is not None:
        raise AtlasError(f"dbt could not {order[0]} the project: {answer.exception}") from answer.exception
    return answer


def _table(node: Any) -> str:
    return f"{node.schema}.{node.name}"


def _models(manifest: Any, stage: str) -> set[str]:
    return {key for key, node in manifest.nodes.items() if node.resource_type == "model" and stage in node.tags}


def built(stage: str, folder: Path) -> tuple[str, ...]:
    """Tables that a stage builds."""
    manifest = _manifest(folder)
    return tuple(sorted(_table(manifest.nodes[key]) for key in _models(manifest, stage)))


def outside(stage: str, folder: Path) -> tuple[str, ...]:
    """Tables that a stage reads and does not build."""
    manifest = _manifest(folder)
    nodes = {**manifest.nodes, **manifest.sources}
    mine = _models(manifest, stage)
    tests = {key for key, node in manifest.nodes.items() if node.resource_type == "test" and mine & set(node.depends_on.nodes)}
    read = {parent for key in mine | tests for parent in manifest.nodes[key].depends_on.nodes}
    return tuple(sorted(_table(nodes[key]) for key in read - mine))


def build(stage: str, folder: Path, variables: Mapping[str, object], partition: str) -> DbtRun:
    """Build the models of a stage and run their tests, each table before the ones that read it."""
    manifest = _manifest(folder)
    nodes = {**manifest.nodes, **manifest.sources}
    answer = _invoke(folder, ["build", "--select", f"tag:{stage}", "--exclude-resource-type", "unit_test"], variables, manifest)
    models: list[DbtModel] = []
    checks: list[CheckResult] = []
    for result in answer.result.results:
        node = nodes[result.node.unique_id]
        if str(result.status) == "skipped":
            continue  # something that it needs is wrong, and that has its own result
        if node.resource_type == "test":
            checks.append(_check(node, result, nodes, partition))
        elif str(result.status) == "error":
            raise AtlasError(f"the model {_table(node)} failed: {result.message}")
        elif str(result.status) == "success":
            models.append(DbtModel(_table(node), tuple(_table(nodes[key]) for key in node.depends_on.nodes if key in nodes)))
    return DbtRun(tuple(models), tuple(checks))


def _check(node: Any, result: Any, nodes: Mapping[str, Any], partition: str) -> CheckResult:
    meta: Mapping[str, str] = node.config.meta
    kind = node.test_metadata.name if getattr(node, "test_metadata", None) else ""
    dataset = meta.get("dataset") or _table(nodes[node.attached_node or node.depends_on.nodes[0]])
    status, failures = str(result.status), result.failures
    detail = "passed" if status == "pass" else f"{failures} rows; {result.message}"
    dimension = Dimension(meta["dimension"]) if "dimension" in meta else _DIMENSIONS.get(kind, Dimension.CONSISTENCY)
    blocking = str(node.config.severity).lower() == "error"
    observed = None if failures is None else float(failures)
    return CheckResult(node.name, dimension, dataset, status == "pass", blocking, detail, partition, observed, 0.0)
