"""Checks the configuration files that the repository has: Compose and Prometheus.

It looks for them in the folders of the architecture, so whoever adds one touches no workflow: fragments in
``infra/stack/*.yaml``, and for Prometheus ``prometheus.yml``, ``rules/*.yml`` and ``tests/*.yml`` anywhere in ``infra``.
"""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path
from typing import cast

import yaml

_COMPOSE = ("compose.yaml", "infra/stack/*.yaml", "tests/stack/*/compose.yaml")
_PROMETHEUS = (
    ("infra/**/prometheus.yml", ("check", "config")),
    ("infra/**/rules/*.yml", ("check", "rules")),
    ("infra/**/tests/*.yml", ("test", "rules")),
)


def _compose(root: Path) -> list[Path]:
    return [path for pattern in _COMPOSE for path in sorted(root.glob(pattern))]


def checks(root: Path) -> list[list[str]]:
    """The orders to run, one for each file."""
    compose = [["docker", "compose", "--file", str(path), "config", "--quiet"] for path in _compose(root)]
    return compose + [["promtool", *order, str(path)] for pattern, order in _PROMETHEUS for path in sorted(root.glob(pattern))]


def problems(root: Path) -> list[str]:
    """What a service has that the platform does not allow."""
    found: list[str] = []
    for path in _compose(root):
        content = cast("dict[str, dict[str, dict[str, object]] | None]", yaml.safe_load(path.read_text(encoding="utf-8")) or {})
        found += [f"{path.relative_to(root)}: {name} {problem}" for name, service in (content.get("services") or {}).items() for problem in _service(service)]
    return found


def _service(service: dict[str, object]) -> list[str]:
    found: list[str] = []
    if "mem_limit" not in service:
        found.append("has no mem_limit")
    if "image" in service and "build" not in service and not re.search(r"@sha256:[0-9a-f]{64}$", str(service["image"])):
        found.append("does not fix its image by digest")
    if any(not str(port).startswith("127.0.0.1:") for port in cast("list[object]", service.get("ports") or [])):
        found.append("publishes a port outside 127.0.0.1")
    if service.get("privileged"):
        found.append("is privileged")
    return found


def main() -> int:
    root = Path.cwd()
    found = problems(root)
    print(*found, sep="\n", end="\n" if found else "")
    failed = 0
    for order in checks(root):
        print("$", *order, flush=True)
        failed += subprocess.run(order, check=False).returncode != 0
    return 1 if found or failed else 0


if __name__ == "__main__":
    sys.exit(main())
