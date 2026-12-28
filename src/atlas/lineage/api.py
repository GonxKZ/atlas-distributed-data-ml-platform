"""What the module of lineage offers. See ``atlas.modules.Lineage``."""

from __future__ import annotations

from sqlalchemy import Engine

from atlas.core.lineage import LineageEmitter
from atlas.lineage.emitter import ControlEmitter


def open_emitter(control: Engine) -> LineageEmitter:
    return ControlEmitter(control)
