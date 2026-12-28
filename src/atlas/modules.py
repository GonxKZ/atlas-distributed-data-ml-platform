"""What each module offers to the others, in a form that Pyright can compare with the code.

Every module has these functions in ``atlas/<module>/api.py`` with exactly these signatures, and a one-line test assigns
that file to its protocol: a signature that changes fails in the pull request that changes it. The ``__init__.py`` of a
module keeps only a docstring, so that ``atlas --help`` loads nothing heavy. From another module nobody imports anything
else, except three files of shared code: ``events/operator.py``, ``features/matrix.py`` and ``models/metrics.py``.

Rules for all of them:
- the same call twice leaves the same tables;
- whatever reads the lake or writes anywhere goes inside ``atlas.runtime.step``;
- ``day`` is a closed UTC day, and an ``actor`` is whoever gives the order.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import date
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Protocol

from atlas.core.checks import CheckResult
from atlas.core.clock import MINUTE, Micros
from atlas.core.events import Decoder, Position, Scan
from atlas.core.features import FeatureService, FeatureView, Floats, TrainingSet
from atlas.core.lineage import DatasetRef, LineageEvent
from atlas.core.models import Candidate, GateReport, Model, Period, Split
from atlas.core.ports import EventLog
from atlas.core.predictions import Prediction, PredictionRecord, PredictionRequest
from atlas.core.settings import Paths
from atlas.runtime import Runtime

if TYPE_CHECKING:
    from fastapi import FastAPI

# ---------------------------------------------------------------------------------------------------- simulator


class ChangeKind(StrEnum):
    STRIKE = "strike"
    WIDER_AREA = "wider_area"
    SCANNER_OFFLINE = "scanner_offline"
    UNIT_CHANGE = "unit_change"


@dataclass(frozen=True, slots=True)
class Change:
    kind: ChangeKind
    since: Micros
    until: Micros | None = None


@dataclass(frozen=True, slots=True)
class WorldSpec:
    seed: int
    start: Micros
    days: int
    parcels_per_day: int
    live_from: Micros
    """When the platform starts. Readings uploaded before are history, in Parquet; the rest go through the event log."""
    offline_share: float = 0.30
    beat: Micros | None = MINUTE
    """How often the gateway of a hub says that it is alive. None sends no heartbeats."""
    changes: tuple[Change, ...] = ()


class Company(Protocol):
    """The company that uses the platform. It owns the sources, sends readings, asks and does what it is told."""

    def advance(self, events: EventLog, instant: Micros) -> int:
        """Make every source show what exists at ``instant`` and send the readings uploaded until then. Returns how many."""
        ...

    def requests_until(self, instant: Micros) -> Iterator[tuple[Micros, PredictionRequest]]:
        """Parcels loaded since the last call, in order, each with the moment in which it has to be asked."""
        ...

    def obey(self, prediction: Prediction) -> None:
        """Send the parcel apart if the answer is to reassign it. From then on it arrives on time."""
        ...

    def risk(self, parcel_ids: Sequence[str]) -> Floats:
        """True probability of arriving late if nobody acts. It is the ceiling of any model, and only exists here."""
        ...


class Simulator(Protocol):
    def open_company(self, spec: WorldSpec, paths: Paths) -> AbstractContextManager[Company]:
        """Build the world, write its truth apart and serve the sources that need a process, such as the weather API."""
        ...


# ---------------------------------------------------------------------------------------------------- ingestion


@dataclass(frozen=True, slots=True)
class IngestionReport:
    source: str
    pieces: int
    rows: int
    rejected: int
    mark: str | None


class Ingestion(Protocol):
    def sources(self) -> tuple[str, ...]: ...

    def ingest(self, runtime: Runtime, source: str) -> IngestionReport:
        """Load everything new of one source. A step that dies halfway is finished by the next one."""
        ...


# ---------------------------------------------------------------------------------------------------- events


@dataclass(frozen=True, slots=True)
class StreamReport:
    read: int
    rejected: int
    duplicates: int
    late: int
    windows: int
    watermark: Micros


@dataclass(frozen=True, slots=True)
class ReplayReport:
    fix: str
    found: int
    sent: int
    already_sent: int
    unfixable: int


class LightStream(Protocol):
    def run_once(self) -> StreamReport:
        """Read what is waiting, write the five tables and move the checkpoint. The full profile has the Flink job."""
        ...


class Events(Protocol):
    def encode(self, scan: Scan) -> bytes: ...
    def decoder(self) -> Decoder: ...
    def light_stream(self, runtime: Runtime) -> LightStream: ...

    def replay(self, runtime: Runtime, fix: str, *, actor: str, dry_run: bool = False) -> ReplayReport:
        """Send again, corrected, the messages that were rejected with the code that ``fix`` repairs."""
        ...


# ---------------------------------------------------------------------------------------------------- streaming, only in the full profile


@dataclass(frozen=True, slots=True)
class StreamStatus:
    generation: int
    state: str
    last_checkpoint: int | None
    lag: int | None
    refused: str | None
    """Why the launcher did not start the job, if it did not."""


class Streaming(Protocol):
    def status(self, runtime: Runtime) -> StreamStatus: ...

    def savepoint(self, runtime: Runtime, day: date) -> str:
        """Save the state and tag the five tables. Returns the tag. It also reports the lineage of the job."""
        ...

    def stop(self, runtime: Runtime, *, actor: str) -> str: ...

    def open_generation(self, runtime: Runtime, *, actor: str, reason: str, start_from: str | None = None) -> int: ...

    def rollback(self, runtime: Runtime, tag: str, *, actor: str, reason: str) -> int:
        """Take the state and the five tables back to the tag. Returns the new generation."""
        ...

    def repair(self, runtime: Runtime, day: date, *, actor: str) -> int:
        """Remove what a slow commit of Iceberg 1.12.0 wrote twice. Returns how many rows it removed."""
        ...


# ---------------------------------------------------------------------------------------------------- lake


@dataclass(frozen=True, slots=True)
class MaintenanceReport:
    table: str
    rows: int
    files: int
    size: int
    snapshots: int
    skipped: str | None = None


class LakeOperations(Protocol):
    def migrate(self, runtime: Runtime) -> tuple[str, ...]:
        """Create or extend the tables of ``core/tables.py`` that no other step creates. Returns the ones that changed."""
        ...

    def publish(self, runtime: Runtime, tables: Sequence[str], run_id: str) -> Mapping[str, int]:
        """Move the tag ``published`` of every table to its head, all or none, and leave the old one as ``published-<run_id>``."""
        ...

    def maintain(self, runtime: Runtime, day: date) -> tuple[MaintenanceReport, ...]: ...
    def backup(self, runtime: Runtime, folder: Path) -> Path: ...
    def restore(self, runtime: Runtime, folder: Path) -> tuple[str, ...]: ...
    def rebuild_catalog(self, runtime: Runtime) -> tuple[str, ...]: ...


# ---------------------------------------------------------------------------------------------------- transforms and quality


class Stage(StrEnum):
    FACTS = "facts"
    """Silver, labels, rates and the rest of Gold: every night."""
    TRAINING = "training"
    """The state of every view and the training set: before training."""


@dataclass(frozen=True, slots=True)
class TransformReport:
    stage: Stage
    day: date
    tables: tuple[str, ...]
    checks: tuple[CheckResult, ...]


class Transforms(Protocol):
    def transform(self, runtime: Runtime, stage: Stage, day: date) -> TransformReport:
        """Run dbt for everything closed until the end of ``day`` and save its tests as checks."""
        ...

    def publish_gold(self, runtime: Runtime, stage: Stage, day: date) -> Mapping[str, int]:
        """Refuse if the last result of any blocking check is red. If not, publish the tables and copy the rates in force to ``control``."""
        ...


class Quality(Protocol):
    def check_stream(self, runtime: Runtime, day: date) -> tuple[CheckResult, ...]:
        """No gap, no repetition and no checkpoint committed twice in Bronze. It goes before the transformations."""
        ...

    def check_batches(self, runtime: Runtime, day: date) -> tuple[CheckResult, ...]:
        """Freshness, consistency between layers and anomalies. It goes after the transformations."""
        ...


# ---------------------------------------------------------------------------------------------------- features


class Join(StrEnum):
    VISIBLE = "visible"
    """The value that could be read at the time of the request. The only one that may train a model."""
    HAPPENED = "happened"
    """The value that had happened, read or not. It exists to show the mistake: the gate ``time`` rejects it."""


@dataclass(frozen=True, slots=True)
class PublishReport:
    states: Mapping[str, int]
    """New states by view."""
    predictions: int


@dataclass(frozen=True, slots=True)
class ParityReport:
    day: date
    compared: int
    by_class: Mapping[str, int]

    @property
    def differences(self) -> int:
        """Everything except ``equal`` and ``race``."""
        return sum(count for name, count in self.by_class.items() if name not in {"equal", "race"})


class PublisherProcess(Protocol):
    def run_once(self) -> PublishReport:
        """Publish what changed in every view and take the waiting predictions to the lake.

        It also adds up the rain when a new hour has arrived: whatever goes online passes through here.
        """
        ...


class Features(Protocol):
    def views(self) -> Mapping[str, FeatureView]: ...
    def services(self) -> Mapping[str, FeatureService]: ...

    def open_publisher(self, runtime: Runtime) -> AbstractContextManager[PublisherProcess]:
        """Hold the lock of the publisher while it is open. Raises ``LockedError`` if somebody else has it."""
        ...

    def rebuild_history(self, runtime: Runtime, view: FeatureView) -> int:
        """Estimate what would have been visible before the platform and leave it in ``gold.<view>_history``."""
        ...

    def training_set(self, runtime: Runtime, period: Period, *, join: Join = Join.VISIBLE, at: Mapping[str, int] | None = None) -> TrainingSet:
        """Rows of ``gold.training_set``, from ``published`` or from the snapshots in ``at``."""
        ...

    def check_parity(self, runtime: Runtime, day: date) -> ParityReport: ...


# ---------------------------------------------------------------------------------------------------- models and serving


@dataclass(frozen=True, slots=True)
class LoadedModel:
    version: int
    sha256: str
    service: FeatureService
    split: Split
    """The days it was trained and tested with. Drift compares each new day with the last forty of them."""
    model: Model


class Models(Protocol):
    def train(self, runtime: Runtime, recipe: str, service: FeatureService, data: TrainingSet, split: Split, seed: int) -> Candidate:
        """Fit with the training and validation days and leave the folder of the model in ``paths.work``."""
        ...

    def register(self, runtime: Runtime, candidate: Candidate, *, actor: str) -> int:
        """Store it in MLflow and tag its tables ``training-<version>``. The same candidate twice gives the same version."""
        ...

    def start_shadow(self, runtime: Runtime, version: int, *, actor: str, reason: str) -> None: ...

    def evaluate(self, runtime: Runtime, version: int, data: TrainingSet, *, actor: str, truth: Floats | None = None) -> GateReport:
        """Pass every gate and record the verdict. ``data`` must have the digest that the candidate was trained with.

        ``truth`` is the real probability of each row of ``data``. Only synthetic data has it, and only the caller can get it.
        """
        ...

    def approve(self, runtime: Runtime, version: int, *, actor: str, reason: str) -> None: ...
    def promote(self, runtime: Runtime, version: int, *, expect: int | None, actor: str, reason: str) -> None: ...

    def rollback(self, runtime: Runtime, *, actor: str, reason: str, force: bool = False) -> int:
        """Go back to the version that was serving before this one. Returns it."""
        ...

    def champion(self, runtime: Runtime) -> int | None:
        """Version in service: the last one that ``control.model_events`` says was promoted or rolled back to."""
        ...

    def shadow(self, runtime: Runtime) -> int | None: ...

    def load(self, runtime: Runtime, version: int) -> LoadedModel:
        """Download a version, compare its digest with the registered one and repeat its golden requests before giving it."""
        ...

    def sync(self, runtime: Runtime) -> bool:
        """Point the alias of MLflow at the version in service, for whoever looks at MLflow. True if it was elsewhere."""
        ...

    def prune(self, runtime: Runtime) -> tuple[int, ...]: ...


class Predictor(Protocol):
    @property
    def version(self) -> int | None: ...

    def refresh(self) -> bool:
        """Look in ``control.model_events`` for another version in service or in the shadow, and for new rates."""
        ...

    def predict(self, request: PredictionRequest) -> Prediction:
        """Answer, and leave the record in the outbox. The same ``request_id`` always gets the same answer."""
        ...


class Serving(Protocol):
    def open_predictor(self, runtime: Runtime) -> AbstractContextManager[Predictor]: ...
    def create_app(self, runtime: Runtime) -> FastAPI: ...


# ---------------------------------------------------------------------------------------------------- monitoring and lineage


@dataclass(frozen=True, slots=True)
class Drift:
    feature: str
    distance: float
    threshold: float | None
    """None for the averages of 28 days: they move slowly by themselves and only their distance is recorded."""
    alarmed: bool


@dataclass(frozen=True, slots=True)
class Performance:
    day: date
    version: int | None
    rows: int
    auc: float | None
    log_loss: float
    brier: float
    calibration_gap: float
    cost_per_parcel: float


class Monitoring(Protocol):
    def write_histograms(self, runtime: Runtime, day: date) -> int:
        """Count by group the values that the model in service received that day.

        The groups are cut once per model, from the days it was trained with, and ``edges_version`` is its version. The
        first time that a model serves, the same counts are written for those days, from ``gold.training_set``.
        """
        ...

    def check_drift(self, runtime: Runtime, day: date) -> tuple[Drift, ...]:
        """Distance of every feature to its reference. The alarm needs two days in a row over the threshold."""
        ...

    def measure_performance(self, runtime: Runtime, day: date) -> tuple[Performance, ...]:
        """By version, for the predictions of a day whose labels are closed."""
        ...

    def create_exporter(self, runtime: Runtime) -> FastAPI: ...


@dataclass(frozen=True, slots=True)
class TracedReading:
    position: Position
    payload: bytes
    scan: Scan


@dataclass(frozen=True, slots=True)
class TracedValue:
    column: str
    value: float | None
    event_at: Micros | None
    available_at: Micros | None
    revision: int | None
    source: DatasetRef
    readings: tuple[TracedReading, ...]
    """The scans that were counted, for the windows; empty for a rate or for the rain."""


@dataclass(frozen=True, slots=True)
class Trace:
    prediction: PredictionRecord
    recipe: str | None
    git_commit: str | None
    training_snapshots: Mapping[str, int]
    values: tuple[TracedValue, ...]


class Lineage(Protocol):
    def load_events(self, runtime: Runtime) -> tuple[LineageEvent, ...]: ...

    def reaches(self, events: Sequence[LineageEvent], origin: DatasetRef, target: DatasetRef) -> bool:
        """Whether somebody read ``origin`` and, run after run, ended up writing ``target``. Failed runs do not count."""
        ...

    def trace(self, runtime: Runtime, prediction_id: str) -> Trace: ...


# ---------------------------------------------------------------------------------------------------- backfill, only in the full profile


@dataclass(frozen=True, slots=True)
class BranchReport:
    day: date
    branch: str
    rows: int
    only_in_branch: int
    only_in_main: int
    different: int


class Backfill(Protocol):
    """The Spark program that fills the branch is Java and shares the decoder of the stream job. This is what comes after."""

    def review(self, runtime: Runtime, day: date) -> BranchReport: ...

    def publish_branch(self, runtime: Runtime, day: date, *, actor: str) -> BranchReport:
        """Refuse if ``main`` moved since the branch was cut. After it, the day has to be transformed again."""
        ...
