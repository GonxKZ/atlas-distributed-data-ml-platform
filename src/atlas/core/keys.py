"""Identifiers that make a repeated step harmless.

Each leg of the pipeline has its own key: the position in Kafka up to Bronze, the event id up to Silver and
the ingestion key for files and extracts.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from random import Random
from typing import Final
from uuid import NAMESPACE_URL, UUID, uuid5

from atlas.core.clock import MILLISECOND, Micros

NAMESPACE: Final = uuid5(NAMESPACE_URL, "https://github.com/GonxKZ/atlas-distributed-data-ml-platform")


def natural_event_id(source: str, kind: str, key: str, version: str) -> str:
    """Id of an event that already has a natural key: extracting the same row twice gives the same id."""
    return str(uuid5(NAMESPACE, json.dumps([source, kind, key, version])))


def fresh_event_id(now: Micros, randomness: Random) -> str:
    """UUIDv7 (RFC 9562) for a fact with no natural key. Its source stores it before the first attempt to send it."""
    milliseconds = (now // MILLISECOND) & ((1 << 48) - 1)
    value = milliseconds << 80 | 0x7 << 76 | randomness.getrandbits(12) << 64 | 0b10 << 62 | randomness.getrandbits(62)
    return str(UUID(int=value))


def ingestion_key(source: str, connector_version: str, identity: str) -> str:
    """Key of one slice of a source. Every row of the slice carries it in the column ``_batch_id``."""
    return hashlib.sha256(json.dumps([source, connector_version, identity]).encode()).hexdigest()


def file_digest(path: Path) -> str:
    """Identity of a loose file: its content, so a renamed copy is still the same file."""
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()
