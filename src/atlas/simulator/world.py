"""What really happens in the simulated company. Nobody else can see it: the platform only gets what the company shows.

With ``t`` in hours, the congestion of a hub follows ``ds = -0.25 s dt + 0.55 dW``, its incidents are a Poisson process
of ``4 exp(0.8 s)`` per hour, and a parcel is late with probability::

    logit p = -2.05 + s(hub, t) + c(courier) + z(zone) + 0.09 (km - 6) + 0.10 min(rain of 3 h, 8) - 0.12 (promise - 8) + e(type)

The draws keep the order of the generator with which the limits of the gates were chosen, so a seed gives the same world
here. Whatever that generator did not have takes random numbers of its own, and does not move the others.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

import numpy as np
from numpy.typing import NDArray

from atlas.core.clock import DAY, HOUR, MINUTE
from atlas.core.errors import ConfigurationError
from atlas.core.features import Floats, Instants
from atlas.core.predictions import ParcelType
from atlas.modules import WorldSpec

HUBS, COURIERS, ZONES = 12, 240, 150
PARCEL_TYPES: Final = tuple(ParcelType)
_TYPE_SHARE: Final = (0.25, 0.35, 0.25, 0.12, 0.03)
_TYPE_EFFECT: Final = np.array([0, 0, 0.1, 0.35, 0.7])
_REFERENCE_OFFLINE: Final = 0.30
_STEP: Final = 1 / 12
"""Hours between two values of the congestion."""

type Integers = NDArray[np.int64]
type Flags = NDArray[np.bool_]


@dataclass(frozen=True, slots=True)
class Incidents:
    hub: Integers
    happened_at: Instants
    uploaded_at: Instants


@dataclass(frozen=True, slots=True)
class Parcels:
    """In the order in which they are loaded. Hubs, couriers and zones are counted from 1."""

    names: tuple[str, ...]
    hub: Integers
    courier: Integers
    zone: Integers
    kind: Integers
    """Position in ``PARCEL_TYPES``."""
    distance_km: Floats
    first_distance_km: Floats
    """What the order said until it was corrected. The same as ``distance_km`` if it never was."""
    created_at: Instants
    corrected_at: Instants
    """0 if the order was never corrected."""
    visible_after: Instants
    """Time between the date of a version and the end of the transaction that shows it."""
    loaded_at: Instants
    promised_at: Instants
    risk: Floats
    """Probability of arriving late if nobody acts."""
    late: Flags
    arrives_late_at: Instants
    arrives_on_time_at: Instants
    loading_upload: Instants
    arrival_upload: Instants


@dataclass(frozen=True, slots=True)
class World:
    incidents: Incidents
    parcels: Parcels


def build_world(spec: WorldSpec) -> World:
    _check(spec)
    r = np.random.default_rng(spec.seed)

    # Congestion, rain and incidents of every hub.
    steps = int(spec.days * 24 / _STEP) + 1
    congestion = np.zeros((HUBS, steps))
    congestion[:, 0] = r.normal(0, 0.78, HUBS)
    for i in range(1, steps):
        congestion[:, i] = congestion[:, i - 1] * (1 - 0.25 * _STEP) + 0.55 * np.sqrt(_STEP) * r.normal(size=HUBS)
    hours = spec.days * 24 + 1
    wet = np.zeros(hours, bool)
    for i in range(1, hours):
        wet[i] = r.random() < (0.86 if wet[i - 1] else 0.025)
    rain = np.where(wet[None, :] & (r.random((HUBS, hours)) < 0.8), r.gamma(1.2, 1.5, (HUBS, hours)), 0)
    rain = rain + np.roll(rain, 1, 1) + np.roll(rain, 2, 1)
    counts = r.poisson(4 * _STEP * np.exp(0.8 * congestion))
    hub, step = np.nonzero(counts)
    repeats = counts[hub, step]
    incident_hub, incident = np.repeat(hub, repeats), np.repeat(step * _STEP, repeats)
    incident = incident + r.uniform(0, _STEP, len(incident))
    upload = _upload_delay(r, len(incident), _REFERENCE_OFFLINE)

    # Parcels, in the order in which they are loaded.
    size = spec.days * spec.parcels_per_day
    day = r.integers(0, spec.days, size)
    loaded = np.sort(day * 24 + np.clip(r.normal(10.5, 2.2, size), 6, 19))
    courier = r.integers(0, COURIERS, size)
    parcel_hub, zone, km = courier % HUBS, r.integers(0, ZONES, size), r.gamma(3, 2, size)
    promise, kind = r.choice([6.0, 8, 10, 12], size, p=[0.2, 0.4, 0.25, 0.15]), r.choice(5, size, p=_TYPE_SHARE)
    by_courier, by_zone = r.normal(0, 0.55, COURIERS), r.normal(0, 0.35, ZONES)
    logit = (
        -2.05
        + congestion[parcel_hub, (loaded / _STEP).astype(int)]
        + by_courier[courier]
        + by_zone[zone]
        + 0.09 * (km - 6)
        + 0.10 * np.minimum(rain[parcel_hub, loaded.astype(int)], 8)
        - 0.12 * (promise - 8)
        + _TYPE_EFFECT[kind]
    )
    risk = 1 / (1 + np.exp(-logit))
    late = r.random(size) < risk

    # From here on, nothing touches the numbers of the reference.
    if spec.offline_share != _REFERENCE_OFFLINE:
        upload = _upload_delay(np.random.default_rng([spec.seed, 1]), len(incident), spec.offline_share)
    happened_at = spec.start + _micros(incident)
    loaded_at = spec.start + _micros(loaded)
    promised_at = loaded_at + _micros(promise)
    r = np.random.default_rng([spec.seed, 2])
    waits = np.where(r.random(size) < 0.05, r.uniform(12, 40, size), 0)
    arrives_late_at = promised_at + np.maximum(_micros(r.gamma(1.5, 4, size) + waits), 1)
    arrives_on_time_at = loaded_at + np.maximum(_micros(promise * r.beta(2.2, 2.8, size)), 1)
    created_at = loaded_at - _micros(r.uniform(2, 30, size))
    corrected = r.random(size) < 0.03
    corrected_at = np.where(corrected, created_at + r.integers(10 * MINUTE, 48 * HOUR, size), 0)
    slow = r.random(size) < 0.1
    visible_after = np.where(slow, r.integers(10 * MINUTE, 90 * MINUTE, size), r.integers(0, MINUTE // 2, size))
    first_km = np.where(corrected, np.minimum(km * r.uniform(0.6, 1.5, size), 200), km)
    parcels = Parcels(
        names=tuple(f"P{number:06d}" for number in range(1, size + 1)),
        hub=parcel_hub + 1,
        courier=courier + 1,
        zone=zone + 1,
        kind=kind,
        distance_km=km,
        first_distance_km=first_km,
        created_at=created_at,
        corrected_at=corrected_at,
        visible_after=visible_after,
        loaded_at=loaded_at,
        promised_at=promised_at,
        risk=risk,
        late=late,
        arrives_late_at=arrives_late_at,
        arrives_on_time_at=arrives_on_time_at,
        loading_upload=_micros(_upload_delay(r, size, spec.offline_share)),
        arrival_upload=_micros(_upload_delay(r, size, spec.offline_share)),
    )
    return World(Incidents(incident_hub + 1, happened_at, happened_at + _micros(upload)), parcels)


def _check(spec: WorldSpec) -> None:
    if spec.start % DAY or not spec.start <= spec.live_from <= spec.start + spec.days * DAY:
        raise ConfigurationError("a world starts at midnight in UTC, and the platform starts at some point of it")
    if spec.changes:
        raise ConfigurationError("this simulator cannot change the world halfway yet")


def _upload_delay(r: np.random.Generator, size: int, offline_share: float) -> Floats:
    """Hours until a reading is uploaded: seconds with coverage, up to nine hours without it."""
    delay = r.uniform(1, 60, size) / 3600
    offline = r.random(size) < offline_share
    delay[offline] = r.uniform(0.5, 9, offline.sum())
    return delay


def _micros(hours: Floats) -> Instants:
    return np.rint(hours * HOUR).astype(np.int64)
