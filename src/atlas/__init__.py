"""Atlas: a data platform and the models that run on it."""

import os
from collections.abc import Mapping
from typing import Final

SWITCHES: Final[Mapping[str, str]] = {
    "DO_NOT_TRACK": "1",
    "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    "DAGSTER_DISABLE_TELEMETRY": "yes",
    "MLFLOW_DISABLE_TELEMETRY": "true",
    "MLFLOW_DISABLE_AGENT_HINT": "1",
}
"""Several libraries report how they are used unless somebody says no, and they look at it when they are imported.

This is the first module that loads, so it says no for all of them. Whatever the person has already set stays as it is.
An empty variable decides nothing, and that is how Compose passes one that nobody has defined.
"""

for _name, _value in SWITCHES.items():
    if not os.environ.get(_name):
        os.environ[_name] = _value
