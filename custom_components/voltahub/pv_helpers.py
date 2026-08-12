"""Helper functions for the PV forecast sensors — the same functionality as the
official Forecast.Solar integration (now/this hour/next hour/remaining/
today/tomorrow/peak moment), but working on our own quarter-hour data
({"ts": ISO timestamp, "production_kwh": float}) instead of a separate quarter-index
+ run_date pair."""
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
    """Timestamp of the quarter-hour with the highest production — None if there
    is (not yet) any quarter-hour data (e.g. forecast not yet fetched)."""
    if not quarters:
        return None
    peak = max(quarters, key=lambda q: q["production_kwh"])
    return dt_util.parse_datetime(peak["ts"])
