"""Hulpfuncties voor de PV-forecast-sensoren — zelfde functionaliteit als de
officiële Forecast.Solar-integratie (nu/dit uur/volgend uur/resterend/
vandaag/morgen/piekmoment), maar werkend op onze eigen kwartierdata
({"ts": ISO-timestamp, "production_kwh": float}) i.p.v. een los quarter-index
+ run_date-paar."""
from __future__ import annotations

from datetime import datetime

from homeassistant.util import dt as dt_util

Quarters = list[dict]


def _quarter_index(ts: str) -> int:
    local = dt_util.as_local(dt_util.parse_datetime(ts))
    return local.hour * 4 + local.minute // 15


def index_by_quarter(quarters: Quarters) -> dict[int, float]:
    return {_quarter_index(q["ts"]): q["production_kwh"] for q in quarters}


def current_quarter(now: datetime) -> int:
    local = dt_util.as_local(now)
    return local.hour * 4 + local.minute // 15


def get_production_for_quarter(idx_map: dict[int, float], quarter: int) -> float:
    return idx_map.get(quarter, 0.0)


def get_current_production(idx_map: dict[int, float], now: datetime) -> float:
    return get_production_for_quarter(idx_map, current_quarter(now))


def get_current_hour_production(idx_map: dict[int, float], now: datetime) -> float:
    base = (current_quarter(now) // 4) * 4
    return round(sum(get_production_for_quarter(idx_map, base + i) for i in range(4)), 4)


def get_next_hour_production(idx_map: dict[int, float], now: datetime) -> float:
    base = ((current_quarter(now) // 4) + 1) * 4
    if base >= 96:
        return 0.0
    return round(sum(get_production_for_quarter(idx_map, base + i) for i in range(4)), 4)


def get_remaining_production(idx_map: dict[int, float], now: datetime) -> float:
    cq = current_quarter(now)
    return round(sum(v for k, v in idx_map.items() if k >= cq), 4)


def peak_quarter_ts(quarters: Quarters) -> datetime | None:
    """Timestamp van het kwartier met de hoogste productie — None als er
    (nog) geen kwartierdata is (bv. forecast nog niet opgehaald)."""
    if not quarters:
        return None
    peak = max(quarters, key=lambda q: q["production_kwh"])
    return dt_util.parse_datetime(peak["ts"])
