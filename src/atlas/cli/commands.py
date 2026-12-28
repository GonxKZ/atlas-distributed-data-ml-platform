"""``atlas config``."""

from __future__ import annotations

import json
from typing import Annotated

import typer

from atlas.cli.settings import problems, values
from atlas.core.errors import ConfigurationError

app = typer.Typer(name="config", help="Look at the settings, which come from ATLAS_* variables and from /run/secrets.", no_args_is_help=True)


@app.command()
def check() -> None:
    """Say everything that is wrong: a value of another type, and a variable that nobody reads."""
    found = problems()
    if found:
        raise ConfigurationError("\n  ".join(["the configuration is wrong", *found]))
    typer.echo(f"the configuration is right: {len(list(values()))} settings")


@app.command()
def show(as_json: Annotated[bool, typer.Option("--json", help="Print one JSON object.")] = False) -> None:
    """Print every setting with its value. Secrets are hidden."""
    if as_json:
        typer.echo(json.dumps({name: value for name, value, _ in values()}, indent=2))
        return
    for name, value, given in values():
        typer.echo(f"{name}={'' if value is None else value}" + ("" if given else "  (default)"))
