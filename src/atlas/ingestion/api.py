"""What ingestion offers. See ``atlas.modules.Ingestion``."""

from __future__ import annotations

from atlas.ingestion import runner
from atlas.modules import IngestionReport
from atlas.runtime import Runtime


def sources() -> tuple[str, ...]:
    return tuple(sorted(runner.connectors()))


def ingest(runtime: Runtime, source: str) -> IngestionReport:
    return runner.run(runtime, source)
