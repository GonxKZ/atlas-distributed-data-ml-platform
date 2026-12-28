"""Every setting that some module reads, and what is wrong with the ones of this environment."""

from __future__ import annotations

import os
from collections.abc import Iterator, Sequence
from difflib import get_close_matches
from importlib import import_module
from importlib.util import find_spec
from pkgutil import iter_modules

from pydantic import ValidationError

import atlas
from atlas.core.settings import ModuleSettings, unknown_variables, variables


def classes() -> Sequence[type[ModuleSettings]]:
    """The classes of ``atlas/runtime.py`` and of every ``atlas/<module>/settings.py``."""
    names = [f"atlas.{info.name}.settings" for info in iter_modules(atlas.__path__) if info.ispkg]
    modules = [import_module(name) for name in ["atlas.runtime", *(name for name in names if find_spec(name))]]
    return [
        value
        for module in modules
        for value in vars(module).values()
        if isinstance(value, type) and issubclass(value, ModuleSettings) and value is not ModuleSettings and value.__module__ == module.__name__
    ]


def problems() -> list[str]:
    """Values of the wrong type and variables that nobody reads. A mistyped name would be ignored in silence."""
    known, found = classes(), list[str]()
    for kind in known:
        try:
            kind()
        except ValidationError as error:
            found += explained(error)
    readable = sorted(name for kind in known for name in variables(kind))
    for name in unknown_variables(os.environ, known):
        near = get_close_matches(name.upper(), readable, 1)
        found.append(f"{name}: nobody reads it" + (f". Did you mean {near[0]}?" if near else ""))
    return found


def explained(error: ValidationError) -> list[str]:
    """What is wrong by variable, without its value, which can be a password. Nothing if the error is not of a setting."""
    kind = next((kind for kind in classes() if kind.__name__ == error.title), None)
    prefix = kind and kind.model_config.get("env_prefix")
    return [f"{prefix}{detail['loc'][0]}".upper() + f": {detail['msg']}" for detail in error.errors(include_input=False)] if prefix else []


def values() -> Iterator[tuple[str, object, bool]]:
    """Name, value and whether somebody has set it. A secret is only a row of asterisks."""
    for kind in classes():
        settings, prefix = kind(), kind.model_config.get("env_prefix", "")
        for name, value in settings.model_dump(mode="json").items():
            yield f"{prefix}{name}".upper(), value, name in settings.model_fields_set
