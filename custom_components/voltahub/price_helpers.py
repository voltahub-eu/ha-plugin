"""Helper functions for the price sensors — the same kind of derived values as the
official EnergyZero integration (current/next hour, percentage of the
highest price, number of quarter-hours priced at or below the current level),
but computed on our own quarter-hour/hour series instead of their separate
EnergyPrices object."""
from __future__ import annotations

from datetime import datetime, timedelta

from homeassistant.util import dt as dt_util


def _price_at(points: list[dict], field: str, target: datetime) -> float | None:
    """Price from `points` (each with 'ts' + `field`) for the interval in which
    `target` falls — quarter-hour for electricity, hour for gas, so simply the
    last point with ts <= target."""
    target = dt_util.as_utc(target)
    best = None
    for p in points:
        ts = dt_util.parse_datetime(p["ts"])
        if ts is None or ts > target:
            continue
        if best is None or ts > dt_util.parse_datetime(best["ts"]):
            best = p
    return best.get(field) if best else None


def current_price(points: list[dict], field: str) -> float | None:
    return _price_at(points, field, dt_util.utcnow())


def next_price(points: list[dict], field: str, interval_minutes: int) -> float | None:
    return _price_at(points, field, dt_util.utcnow() + timedelta(minutes=interval_minutes))


def previous_price(points: list[dict], field: str, interval_minutes: int) -> float | None:
    return _price_at(points, field, dt_util.utcnow() - timedelta(minutes=interval_minutes))


def pct_of_max(current: float | None, highest: float | None) -> float | None:
    if current is None or not highest:
        return None
    return round((current / highest) * 100, 2)


def intervals_priced_equal_or_lower(points: list[dict], field: str, current: float | None) -> int | None:
    """Number of intervals (quarter-hours for electricity, hours for gas) in the
    series with a price <= the current one — 0 if the current moment is the most expensive."""
    if current is None:
        return None
    return sum(1 for p in points if p.get(field) is not None and p[field] <= current)


def day_by_date(commodity_data: dict | None, target_date: str) -> dict | None:
    if not commodity_data:
        return None
    for d in commodity_data.get("days", []):
        if d["date"] == target_date:
            return d
    return None


def future_points(today_day: dict | None, tomorrow_day: dict | None) -> list[dict]:
    """Points from now until the end of the known data (rest of today +
    tomorrow, if already known) — for 'next lowest/highest
    price' sensors that aren't tied to the calendar day 'today'."""
    now = dt_util.utcnow()
    points = [p for p in (today_day or {}).get("prices", []) if (dt_util.parse_datetime(p["ts"]) or now) >= now]
    points += (tomorrow_day or {}).get("prices", [])
    return points


def day_stats(points: list[dict], field: str) -> dict:
    """Average/lowest/highest (+timestamp) for a single price field — always
    computed client-side (instead of using the backend's precomputed
    purchase_ stats, which only exist for 'bare') so that
    bare and all-in are treated the same way."""
    vals = [(p["ts"], p[field]) for p in points if p.get(field) is not None]
    if not vals:
        return {"average": None, "lowest": None, "lowest_ts": None, "highest": None, "highest_ts": None}
    values = [v for _, v in vals]
    lowest_ts, lowest = min(vals, key=lambda x: x[1])
    highest_ts, highest = max(vals, key=lambda x: x[1])
    return {
        "average": round(sum(values) / len(values), 5),
        "lowest": round(lowest, 5), "lowest_ts": lowest_ts,
        "highest": round(highest, 5), "highest_ts": highest_ts,
    }
