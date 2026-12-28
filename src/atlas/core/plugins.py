"""Finds the pieces of a kind by looking inside a package, so that adding one never touches a shared file."""

from __future__ import annotations

from importlib import import_module
from pkgutil import iter_modules

from atlas.core.errors import ConfigurationError


def discover[T](package: str, kind: type[T]) -> dict[str, T]:
    """Instances of ``kind`` that the modules of ``package`` define, by their ``name``.

    A module that does not import is an error, and so are two pieces with the same name: a component that goes
    missing in silence would be worse than a failed start.
    """
    root = import_module(package)
    found: dict[str, T] = {}
    for info in iter_modules(root.__path__):
        module = import_module(f"{package}.{info.name}")
        for value in vars(module).values():
            if not isinstance(value, kind) or isinstance(value, type):
                continue
            name = getattr(value, "name", None)
            if not isinstance(name, str):
                raise ConfigurationError(f"{module.__name__} defines a {kind.__name__} without a name")
            if name in found and found[name] is not value:
                raise ConfigurationError(f"two {kind.__name__} are called {name}; the second one is in {module.__name__}")
            found[name] = value
    return found
