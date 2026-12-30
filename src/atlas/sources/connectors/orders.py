"""Orders of the company, with every correction that is seen on time."""

from __future__ import annotations

from atlas.sources.sql import SqlTable

orders = SqlTable("orders", "1", "orders", table="orders", changed="updated_at")
