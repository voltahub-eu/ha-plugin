"""Reading-vorm en collect()-contract, getrimd van
mtd-agent/core/plugin.py — geen execute()/actuatie, geen run_blocking() nodig
(HA's aiohttp-sessie is al async-native, dus geen blocking I/O te wrappen)."""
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
    # Alleen gevuld voor readings uit een bestaande HA-entiteit (ha_entity
    # source_mode, zie discovery.py) — device_poll-bronnen (rechtstreekse
    # HomeWizard-API-poll) laten dit leeg, want die gaan via de vaste
    # homewizard_p1-vertaaltabel op het platform, die dit niet nodig heeft.
    device_class: str | None = None
    friendly_name: str | None = None
