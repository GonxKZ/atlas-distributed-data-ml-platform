"""Prices, penalties and costs of each type of parcel."""

from __future__ import annotations

from atlas.sources.files import Files, from_spreadsheet

rates = Files("rates", "1", "rates", "rates", from_spreadsheet)
