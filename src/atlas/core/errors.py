"""Errors that a caller can tell apart. The command line turns each one into an exit code."""

from __future__ import annotations


class AtlasError(Exception):
    exit_code = 1


class ConfigurationError(AtlasError):
    """Something that will not fix itself by trying again."""

    exit_code = 2


class RefusedError(AtlasError):
    """A safeguard stopped the step: a gate, a missing approval, state that does not match the tables."""

    exit_code = 3


class ConflictError(AtlasError):
    """Somebody else moved first. Read again and decide."""

    exit_code = 4


class LockedError(AtlasError):
    exit_code = 5


class LeaseLostError(AtlasError):
    exit_code = 5


class NotDeliveredError(AtlasError):
    """Messages without acknowledgement. The mark of the source must not move."""

    exit_code = 6
