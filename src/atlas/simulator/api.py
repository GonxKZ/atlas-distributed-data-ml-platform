"""What the simulator offers. See ``atlas.modules.Simulator``.

It has the three sources of the light run and no dated changes yet. A gateway derives the id of a reading from the fact
itself, so a second start sends the same ids again; it does not keep them on disk.
"""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager

from atlas.core.settings import Paths
from atlas.modules import Company, WorldSpec
from atlas.simulator.company import SimulatedCompany
from atlas.simulator.world import build_world


@contextmanager
def open_company(spec: WorldSpec, paths: Paths) -> Generator[Company]:
    company = SimulatedCompany(spec, build_world(spec), paths)
    try:
        yield company
    finally:
        company.close()
