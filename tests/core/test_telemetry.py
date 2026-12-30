"""No library tells anybody how Atlas is used, unless whoever runs it has asked for it."""

from __future__ import annotations

import json
import os
import subprocess
import sys

from atlas import SWITCHES

ASK = "import json, os, atlas.core.clock; print(json.dumps(dict(os.environ)))"


def _environment(**given: str) -> dict[str, str]:
    """What a new process sees after loading any module of Atlas."""
    clean = {name: value for name, value in os.environ.items() if name not in SWITCHES}
    done = subprocess.run([sys.executable, "-c", ASK], env={**clean, **given}, capture_output=True, text=True, check=True)
    return json.loads(done.stdout)


def test_the_first_module_that_loads_switches_it_off() -> None:
    assert SWITCHES.keys() >= {"DO_NOT_TRACK", "DBT_SEND_ANONYMOUS_USAGE_STATS", "MLFLOW_DISABLE_TELEMETRY", "DAGSTER_DISABLE_TELEMETRY"}
    assert SWITCHES.items() <= _environment().items()


def test_what_a_person_has_decided_is_respected() -> None:
    assert _environment(MLFLOW_DISABLE_TELEMETRY="false")["MLFLOW_DISABLE_TELEMETRY"] == "false"


def test_an_empty_variable_decides_nothing() -> None:
    """Compose passes an empty one when nobody has defined it, and dbt reads that as a yes."""
    assert SWITCHES.items() <= _environment(**dict.fromkeys(SWITCHES, "")).items()


def test_the_libraries_agree_that_it_is_off() -> None:
    """Without Atlas, MLflow would report. With it, not.

    MLflow also keeps quiet in tests and in CI, so those variables are taken away to see who switches it off. And its own
    first module calls home when it loads, so here only the one that decides is loaded, inside an empty package.
    """
    alone = """
import importlib.util, sys, types
package = types.ModuleType("mlflow")
package.__path__ = list(importlib.util.find_spec("mlflow").submodule_search_locations)
sys.modules["mlflow"] = package
from mlflow.telemetry.utils import is_telemetry_disabled
print(is_telemetry_disabled())
"""

    def disabled(first: str) -> str:
        environment = {name: os.environ[name] for name in ("PATH", "HOME")}
        return subprocess.run([sys.executable, "-c", first + alone], env=environment, capture_output=True, text=True, check=True).stdout.strip()

    assert disabled("") == "False"
    assert disabled("import atlas") == "True"
