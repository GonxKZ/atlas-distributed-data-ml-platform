"""The command ``atlas``. Every module adds its own orders by having a ``commands.py``.

Neither this file nor the top of a ``commands.py`` imports anything heavy: each order brings what it needs when it runs.
"""

from __future__ import annotations

import logging
import sys
from collections.abc import Mapping
from importlib import import_module
from importlib.util import find_spec
from pkgutil import iter_modules

import typer
from pydantic import ValidationError

import atlas
from atlas.cli.settings import explained
from atlas.core.errors import AtlasError, ConfigurationError


def groups() -> Mapping[str, typer.Typer]:
    """The ``app`` of every ``atlas/<module>/commands.py``, by its name."""
    found: dict[str, typer.Typer] = {}
    for info in iter_modules(atlas.__path__):
        name = f"atlas.{info.name}.commands"
        if not info.ispkg or find_spec(name) is None:
            continue
        group: typer.Typer = import_module(name).app
        called = group.info.name
        if not isinstance(called, str):
            raise ConfigurationError(f"the app of {name} has no name")
        if called in found or called == migrate.__name__:
            raise ConfigurationError(f"two groups of orders are called {called}; the second one is in {name}")
        found[called] = group
    return found


def build() -> typer.Typer:
    app = typer.Typer(
        help="Features, models and predictions, each one with the way back to its source.",
        no_args_is_help=True,
        add_completion=False,
        pretty_exceptions_enable=False,
    )
    app.command()(migrate)
    for group in groups().values():
        app.add_typer(group)
    return app


def migrate() -> None:
    """Create the tables that no other order creates, or add the columns that they lack."""
    from atlas.lake.api import migrate
    from atlas.runtime import open_runtime

    with open_runtime() as runtime:
        changed = migrate(runtime)
    typer.echo("\n".join(changed) if changed else "every table was already up to date")


def main() -> None:
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(name)s: %(message)s")
    try:
        build()(prog_name="atlas")
    except AtlasError as error:
        _leave(str(error), error.exit_code)
    except ValidationError as error:
        problems = explained(error)
        if not problems:
            raise
        _leave("; ".join(problems), ConfigurationError.exit_code)


def _leave(reason: str, code: int) -> None:
    """A reason can quote a file or a row from outside, so what would give orders to the terminal is written as text."""
    shown = "".join(letter if letter.isprintable() or letter == "\n" else repr(letter)[1:-1] for letter in reason)
    typer.echo(f"atlas: {shown}", err=True)
    sys.exit(code)
