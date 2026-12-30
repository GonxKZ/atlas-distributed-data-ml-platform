"""What the run counted, for a person and for a program."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import asdict, dataclass


@dataclass(frozen=True, slots=True)
class Summary:
    seed: int
    days: int
    parcels_per_day: int
    old_readings: int
    """From before the platform, in files."""
    messages: int
    """What the stream read, with the heartbeats."""
    heartbeats: int
    rejected: Mapping[str, int]
    """By code."""
    late: int
    windows: int
    rows: Mapping[str, int]
    """Of the training set, by block."""
    recipe: str
    """The one that did best on the validation days."""
    auc: Mapping[str, float]
    """On the test days, which no recipe has seen."""
    gates: Mapping[int, Mapping[str, bool]]
    """By version."""
    reasons: Mapping[int, str]
    """Why a version did not pass."""
    in_service: tuple[tuple[str, int], ...]
    """Who has been answering, in order: the instant and the version."""
    answers: int
    compared: int
    """Values that were served and are now looked for in the log."""
    differences: int
    traced: str
    """The prediction that was followed back."""
    traced_readings: int

    def as_json(self) -> str:
        return json.dumps(asdict(self), indent=2)


def text(summary: Summary) -> str:
    rejected = ", ".join(f"{count} {code}" for code, count in sorted(summary.rejected.items())) or "none"
    lines = [
        f"seed {summary.seed}, {summary.days} days of {summary.parcels_per_day} parcels (a reduced mode)",
        f"readings   {summary.old_readings} from before the platform and {summary.messages} live messages, {summary.heartbeats} of them heartbeats",
        f"rejected   {sum(summary.rejected.values())}: {rejected}; {summary.late} readings came too late for their window",
        f"windows    {summary.windows}",
        f"rows       {', '.join(f'{count} for {name}' for name, count in summary.rows.items())}",
        f"AUC        {', '.join(f'{value:.4f} {name}' for name, value in summary.auc.items())}",
        "gates",
        *(f"  version {version}: {_verdict(gates, summary.reasons.get(version))}" for version, gates in summary.gates.items()),
        "service",
        *(f"  from {since}, version {version}" for since, version in summary.in_service),
        f"  {summary.answers} answers",
        f"parity     {summary.differences} differences in {summary.compared} values",
        f"trace      the prediction {summary.traced} comes from {summary.traced_readings} messages",
    ]
    return "\n".join(lines)


def _verdict(gates: Mapping[str, bool], reason: str | None) -> str:
    failed = [name for name, passed in gates.items() if not passed]
    return f"stopped by {', '.join(failed)}. {reason}" if failed else f"passed {', '.join(gates)}"
