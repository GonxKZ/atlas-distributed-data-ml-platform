"""What the Dockerfile has to repeat from the code. The rest of the image is proved by running it, in ``tests/stack/image``."""

from __future__ import annotations

import re
from pathlib import Path

from atlas import SWITCHES

ROOT = Path(__file__).resolve().parents[2]


def test_the_image_switches_off_the_same_reports_as_the_code() -> None:
    lines = (ROOT / "Dockerfile").read_text(encoding="utf-8").replace("\\\n", " ").splitlines()
    given = dict(pair for line in lines if line.startswith("ENV ") for pair in re.findall(r"(\w+)=(\S+)", line))
    assert SWITCHES.items() <= given.items()
