"""Reading shape and collect() contract, trimmed down from
mtd-agent/core/plugin.py — no execute()/actuation, no run_blocking() needed
(HA's aiohttp session is already async-native, so there's no blocking I/O to wrap)."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime


@dataclass
class Reading:
    device_id: str
    metric: str
    value: float
    unit: str
    timestamp: datetime
    source: str
    direction: str
    # Only populated for readings from an existing HA entity (ha_entity
    # source_mode, see discovery.py) — device_poll sources (direct
    # HomeWizard API polling) leave this empty, since those go through the
    # fixed homewizard_p1 translation table on the platform, which doesn't need it.
    device_class: str | None = None
    friendly_name: str | None = None
