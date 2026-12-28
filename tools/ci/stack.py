"""Runs one suite of ``tests/stack`` inside its own network, keeps its logs if it fails and removes everything.

The suite declares a service called ``tests`` that waits for the others with the conditions of ``depends_on``; starting it
starts the rest. Compose passes it ``SUITE_EVENT``, ``SUITE_SHARD`` and ``SUITE_SHARDS``. Each run has a project name of its
own, so two of them never share containers.
"""

from __future__ import annotations

import argparse
import signal
import subprocess
import sys
import uuid
from collections.abc import Sequence
from pathlib import Path
from types import FrameType
from typing import IO, cast

if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from tools.ci.plan import EVENTS, Suite, read


def run(suite: Suite, folder: Path, logs: Path, shard: tuple[int, int], event: str) -> int:
    compose = ["docker", "compose", "--project-name", f"atlas-{suite.name}-{uuid.uuid4().hex[:8]}", "--file", str(folder / "compose.yaml")]
    variables = {"SUITE_EVENT": event, "SUITE_SHARD": str(shard[0]), "SUITE_SHARDS": str(shard[1])}
    options = [word for name, value in variables.items() for word in ("--env", f"{name}={value}")]
    draft = logs / f"{suite.name}-{shard[0]}"
    draft.mkdir(parents=True, exist_ok=True)
    previous = signal.signal(signal.SIGTERM, _interrupted)
    code = 1
    try:
        with (draft / "tests.log").open("wb") as copy:
            code = _follow([*compose, "run", "--build", "--rm", "--no-TTY", *options, "tests"], copy, suite.timeout_minutes * 60)
    finally:
        if code:
            _keep(compose, draft)
        else:
            (draft / "tests.log").unlink()
            draft.rmdir()
        subprocess.run([*compose, "--profile", "*", "down", "--volumes", "--remove-orphans", "--rmi", "local", "--timeout", "10"], check=True)
        signal.signal(signal.SIGTERM, previous)
    return code


def _follow(order: list[str], copy: IO[bytes], seconds: int) -> int:
    """Show what the tests print and keep it too."""
    with subprocess.Popen(order, stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as process:
        signal.signal(signal.SIGALRM, _interrupted)
        signal.alarm(seconds)
        try:
            for line in cast("IO[bytes]", process.stdout):
                print(line.decode(errors="replace"), end="", flush=True)
                copy.write(line)
            return process.wait()
        except BaseException:
            process.kill()
            raise
        finally:
            signal.alarm(0)


def _interrupted(number: int, _: FrameType | None) -> None:
    raise SystemExit(f"stopped by {signal.Signals(number).name}: the suite took too long, or somebody cancelled it")


def _keep(compose: list[str], folder: Path) -> None:
    def output(*order: str) -> str:
        done = subprocess.run([*compose, "--profile", "*", *order], capture_output=True, text=True, check=False)
        return done.stdout + done.stderr

    (folder / "containers.txt").write_text(output("ps", "--all"), encoding="utf-8")
    for service in output("config", "--services").split():
        if service != "tests":
            (folder / f"{service}.log").write_text(output("logs", "--no-color", "--timestamps", service), encoding="utf-8")
    print(f"the logs of the suite are in {folder}", file=sys.stderr)


def _shard(text: str) -> tuple[int, int]:
    part, _, total = text.partition("/")
    if not (part.isdigit() and total.isdigit() and 1 <= int(part) <= int(total)):
        raise argparse.ArgumentTypeError("a part is written like 1/3")
    return int(part), int(total)


def main(arguments: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    order = parser.add_subparsers(dest="order", required=True).add_parser("run", help="run the suite of a folder")
    order.add_argument("folder", type=Path)
    order.add_argument("--logs", type=Path, default=Path("build/stack"))
    order.add_argument("--shard", type=_shard, default=(1, 1), metavar="1/3")
    order.add_argument("--event", choices=EVENTS, default=EVENTS[0])
    options = parser.parse_args(arguments)
    return run(read(options.folder), options.folder, options.logs, options.shard, options.event)


if __name__ == "__main__":
    sys.exit(main())
