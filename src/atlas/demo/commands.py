"""``atlas demo``."""

from __future__ import annotations

import shutil
import time
from pathlib import Path
from typing import Annotated

import typer

from atlas.core.errors import RefusedError

app = typer.Typer(name="demo", invoke_without_command=True, subcommand_metavar="")
_MARK = ".atlas-demo"


@app.callback()
def demo(
    seed: Annotated[int, typer.Option(min=0, help="Of the simulated company and of the models.")] = 7,
    days: Annotated[int, typer.Option(help="Length of the simulated period. The last two days are live.")] = 60,
    as_json: Annotated[bool, typer.Option("--json", help="Print the summary as one JSON object.")] = False,
) -> None:
    """Simulate a company and run the whole platform on it, without services: from its files to a rollback of the model.

    It leaves its tables in the folder demo of ATLAS_RUNTIME_HOME, and the next run replaces them.
    """
    from atlas.core.clock import ManualClock
    from atlas.core.settings import Paths, Profile
    from atlas.demo.steps import plan, run
    from atlas.demo.summary import text
    from atlas.runtime import open_runtime

    chosen, begun = plan(seed=seed, days=days), time.monotonic()

    def tell(message: str) -> None:
        typer.echo(f"{time.monotonic() - begun:5.0f} s  {message}", err=True)

    with open_runtime(profile=Profile.LIGHT) as installation, installation.locks.hold("demo", wait=False):
        folder, clock = installation.paths.home / "demo", ManualClock(chosen.spec.live_from)
        clear(folder)
        with open_runtime(profile=Profile.LIGHT, paths=Paths(folder), clock=clock) as runtime:
            summary = run(runtime, clock, chosen, tell)
    typer.echo(summary.as_json() if as_json else text(summary))


def clear(folder: Path) -> None:
    """Leave it empty. What the demo did not create is not deleted."""
    if folder.exists():
        if any(folder.iterdir()) and not (folder / _MARK).is_file():
            raise RefusedError(f"{folder} has files that the demo did not write, and it needs an empty folder: move them or change ATLAS_RUNTIME_HOME")
        shutil.rmtree(folder)
    folder.mkdir(parents=True)
    (folder / _MARK).touch()
