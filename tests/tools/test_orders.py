"""The orders of the documents are run as they are written."""

from __future__ import annotations

from pathlib import Path

import pytest

from tools.ci.orders import blocks, main

DOCUMENT = """# Something

```bash
git clone https://example.org/thing.git
cd thing
echo one > {folder}/one
```

It prints:

```text
rm everything
```

```bash
cat {folder}/one
echo two > {folder}/two
```
"""


@pytest.fixture
def document(tmp_path: Path) -> Path:
    path = tmp_path / "README.md"
    path.write_text(DOCUMENT.format(folder=tmp_path), encoding="utf-8")
    return path


def test_only_the_orders_are_taken_and_the_clone_is_already_there(document: Path, tmp_path: Path) -> None:
    assert blocks(document) == [f"echo one > {tmp_path}/one", f"cat {tmp_path}/one\necho two > {tmp_path}/two"]


def test_they_run_in_order_and_each_one_says_how_long_it_took(document: Path, tmp_path: Path, capfd: pytest.CaptureFixture[str]) -> None:
    assert main([str(document)]) == 0
    assert (tmp_path / "two").read_text() == "two\n"
    said = capfd.readouterr().out
    assert f"$ echo one > {tmp_path}/one\n" in said
    assert said.count(" s\n") == 2


@pytest.mark.parametrize("wrong", ["false\ntrue", "false | cat", "echo $NOBODY_HAS_SET_THIS"])
def test_the_first_that_fails_stops_the_rest(tmp_path: Path, wrong: str) -> None:
    path = tmp_path / "guide.md"
    path.write_text(f"```bash\n{wrong}\n```\n\n```bash\ntouch {tmp_path}/later\n```\n")
    assert main([str(path)]) != 0
    assert not (tmp_path / "later").exists()


@pytest.mark.parametrize("mark", ["sh", "shell", "console", "zsh"])
def test_orders_with_another_mark_would_not_be_run_so_they_are_refused(tmp_path: Path, mark: str) -> None:
    path = tmp_path / "guide.md"
    path.write_text(f"```{mark}\nls\n```\n")
    with pytest.raises(SystemExit, match=rf"guide\.md:1: .*{mark}"):
        blocks(path)


def test_a_document_without_orders_is_a_mistake(tmp_path: Path) -> None:
    path = tmp_path / "guide.md"
    path.write_text("nothing to run")
    with pytest.raises(SystemExit, match="has no orders"):
        blocks(path)
