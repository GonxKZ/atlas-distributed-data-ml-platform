"""The command ``atlas``: it answers at once, finds the orders of every module and says with a number what went wrong."""

from __future__ import annotations

import json
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import typer.main
from typer.testing import CliRunner

import atlas
from atlas.cli.main import build, main
from atlas.core import errors

HEAVY = ("pandas", "mlflow", "dagster", "feast", "dbt", "sklearn", "lightgbm", "pyiceberg", "pyarrow", "duckdb", "numpy", "fastapi")


def _orders(command: Any, path: tuple[str, ...] = ()) -> Iterator[tuple[tuple[str, ...], str]]:
    """Every order with what it says of itself."""
    yield path, command.help
    for name, inner in getattr(command, "commands", {}).items():
        yield from _orders(inner, (*path, name))


@pytest.fixture
def modules(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """A folder whose packages count as modules of Atlas."""
    monkeypatch.setattr(atlas, "__path__", [*atlas.__path__, str(tmp_path)])
    yield tmp_path
    for name in [name for name in sys.modules if name.startswith("atlas.extra")]:
        del sys.modules[name]


def _add(modules: Path, name: str, group: str, body: str = "typer.echo('it works')") -> None:
    folder = modules / name
    folder.mkdir()
    (folder / "__init__.py").write_text("")
    code = f"import typer\nfrom atlas.core.errors import *\napp = typer.Typer(name={group!r})\n\n@app.callback()\ndef group() -> None: ...\n\n"
    (folder / "commands.py").write_text(f"{code}@app.command()\ndef order() -> None:\n    {body}\n")


def _run(*arguments: str, monkeypatch: pytest.MonkeyPatch) -> int:
    monkeypatch.setattr(sys, "argv", ["atlas", *arguments])
    with pytest.raises(SystemExit) as end:
        main()
    return end.value.code if isinstance(end.value.code, int) else 0


def test_help_loads_nothing_heavy() -> None:
    code = f"""
import sys
from atlas.cli.main import main
sys.argv = ["atlas", "--help"]
try:
    main()
except SystemExit:
    print(sorted(set({HEAVY!r}) & sys.modules.keys()))
"""
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True).stdout
    assert out.splitlines()[-1] == "[]"
    assert "demo" in out


def test_every_order_explains_itself() -> None:
    app = build()
    orders = dict(_orders(typer.main.get_command(app)))
    assert {("demo",), ("config", "check"), ("config", "show"), ("migrate",)} <= orders.keys()
    for order, said in orders.items():
        answer = CliRunner().invoke(app, [*order, "--help"])
        assert (answer.exit_code, "Usage:" in answer.output) == (0, True), order
        assert said, order


def test_the_orders_of_a_new_module_appear_by_themselves(modules: Path) -> None:
    _add(modules, "extra", "more")
    answer = CliRunner().invoke(build(), ["more", "order"])
    assert (answer.exit_code, answer.output) == (0, "it works\n")


@pytest.mark.parametrize("name", ["demo", "config", "migrate"])
def test_two_groups_cannot_have_the_same_name(modules: Path, name: str) -> None:
    _add(modules, "extra", name)
    with pytest.raises(errors.ConfigurationError, match=name):
        build()


@pytest.mark.parametrize(
    ("error", "code"),
    [("ConfigurationError", 2), ("RefusedError", 3), ("ConflictError", 4), ("LockedError", 5), ("LeaseLostError", 5), ("NotDeliveredError", 6)],
)
def test_every_error_comes_out_with_its_number(
    modules: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], error: str, code: int
) -> None:
    assert getattr(errors, error).exit_code == code
    _add(modules, "extra", "more", f"raise {error}('this is the reason')")
    assert _run("more", "order", monkeypatch=monkeypatch) == code
    out = capsys.readouterr()
    assert (out.out, out.err) == ("", "atlas: this is the reason\n")


def test_a_wrong_setting_is_an_error_of_configuration_everywhere(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setenv("ATLAS_RUNTIME_PROFILE", "enormous")
    assert _run("migrate", monkeypatch=monkeypatch) == 2
    err = capsys.readouterr().err
    assert "ATLAS_RUNTIME_PROFILE" in err
    assert "Traceback" not in err


def test_a_good_configuration_passes(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setenv("ATLAS_MODELS_SHADOW_HOURS", "12")
    assert _run("config", "check", monkeypatch=monkeypatch) == 0
    assert "right" in capsys.readouterr().out


def test_check_says_everything_that_is_wrong_at_once(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setenv("ATLAS_MODELS_SHADOW_HOURS", "a whole day")
    monkeypatch.setenv("ATLAS_INGESTION_REJECTED_SHARE", "7")
    monkeypatch.setenv("ATLAS_RUNTIME_HOM", "somewhere")
    assert _run("config", "check", monkeypatch=monkeypatch) == 2
    err = capsys.readouterr().err
    assert "ATLAS_MODELS_SHADOW_HOURS" in err
    assert "ATLAS_INGESTION_REJECTED_SHARE" in err
    assert "ATLAS_RUNTIME_HOM: nobody reads it. Did you mean ATLAS_RUNTIME_HOME?" in err
    assert "a whole day" not in err, "a value can be a password that was put in the wrong place"


def test_show_says_every_setting_and_no_secret(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setenv("ATLAS_SOURCES_COMPANY_URL", "postgresql://atlas:hunter2@db/company")
    monkeypatch.setenv("ATLAS_MODELS_SHADOW_HOURS", "12")
    assert _run("config", "show", monkeypatch=monkeypatch) == 0
    lines = dict(line.split("=", 1) for line in capsys.readouterr().out.splitlines())
    assert lines["ATLAS_MODELS_SHADOW_HOURS"] == "12.0"
    assert lines["ATLAS_SERVING_REFRESH_SECONDS"] == "10.0  (default)"
    assert lines["ATLAS_SOURCES_COMPANY_URL"] == "**********"
    assert _run("config", "show", "--json", monkeypatch=monkeypatch) == 0
    out = capsys.readouterr().out
    assert "hunter2" not in out
    assert json.loads(out)["ATLAS_MODELS_SHADOW_HOURS"] == 12


def test_migrate_can_be_repeated(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setenv("ATLAS_RUNTIME_HOME", str(tmp_path / "data"))
    assert _run("migrate", monkeypatch=monkeypatch) == 0
    assert "gold.predictions" in capsys.readouterr().out
    assert _run("migrate", monkeypatch=monkeypatch) == 0
    assert capsys.readouterr().out == "every table was already up to date\n"


def test_a_message_cannot_give_orders_to_the_terminal(modules: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    """It can quote the name of a file, or a row, that somebody from outside has written."""
    _add(modules, "extra_quote", "quote", 'raise RefusedError("the año \\x1b]0;hello\\x07 is wrong\\nand this is another line")')
    assert _run("quote", "order", monkeypatch=monkeypatch) == 3
    said = capsys.readouterr().err
    assert "\x1b" not in said
    assert "\x07" not in said
    assert said.startswith("atlas: the año ")
    assert "is wrong\nand this is another line" in said
