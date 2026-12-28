"""Scans from before the platform, as the old system saved them."""

from __future__ import annotations

from atlas.sources.files import Files, from_parquet

scan_history = Files("scan_history", "1", "scan_history", "scan_history", from_parquet)
