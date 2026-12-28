"""What the module of serving offers. See ``atlas.modules.Serving``."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from typing import TYPE_CHECKING

from atlas.runtime import Runtime
from atlas.serving.predictor import Predictor

if TYPE_CHECKING:
    from fastapi import FastAPI


@contextmanager
def open_predictor(runtime: Runtime) -> Generator[Predictor]:
    yield Predictor(runtime)


def create_app(runtime: Runtime) -> FastAPI:
    from atlas.serving.app import create  # only the service through HTTP needs FastAPI

    return create(runtime)
