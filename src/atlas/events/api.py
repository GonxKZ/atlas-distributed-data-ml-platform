"""What the module of events offers. See ``atlas.modules.Events``.

There is no fix to replay rejected messages with yet, so ``replay`` refuses any name. The messages wait in ``bronze.events``.
"""

from __future__ import annotations

from atlas.core.clock import Clock
from atlas.core.errors import ConfigurationError
from atlas.core.events import SCANS, Decoder, Scan
from atlas.core.ports import EventLog
from atlas.core.settings import Paths, Profile
from atlas.events import avro
from atlas.events.light import LightStream
from atlas.events.log import FileEventLog
from atlas.modules import ReplayReport
from atlas.runtime import Runtime


def open_event_log(profile: Profile, paths: Paths, clock: Clock) -> EventLog:
    if profile is Profile.FULL:
        raise ConfigurationError("the full profile has no event log yet")
    return FileEventLog(paths.state / "events", clock)


def encode(scan: Scan) -> bytes:
    return avro.encode(scan)


def decoder() -> Decoder:
    return avro.ScanDecoder(SCANS)


def light_stream(runtime: Runtime) -> LightStream:
    if runtime.profile is Profile.FULL:
        raise ConfigurationError("the full profile leaves the stream to the Flink job")
    return LightStream(runtime)


def replay(runtime: Runtime, fix: str, *, actor: str, dry_run: bool = False) -> ReplayReport:
    raise ConfigurationError(f"there is no fix called {fix}: none has been written yet")
