"""One-time backfill action for ha_entity links: reads HA's long-term
statistics for the tracked source entities and converts them into Readings,
the same way a live state_changed event does (see discovery.py).
Only meaningful for ha_entity — for device_poll there is by definition no
history predating the link being enabled (we only poll once the integration
is active), so that path deliberately never calls this (see
coordinator.py/button.py).

Long-term statistics only (recorder.statistics.statistics_during_period):
the hourly aggregates that HA's own Energy dashboard uses, retained for
entities with state_class total/total_increasing (energy/gas/water meters)
and not subject to the raw recorder purge (~10 days by default) — this can
therefore pull in potentially months/years of history, as far back as HA has
already built up for that entity. Entities without long-term stats (e.g.
instantaneous power sensors) simply have nothing to backfill —
raw recorder history is deliberately not (any longer) a fallback for this,
since it never reaches back further than what live polling already captures
anyway.

Important: we only use long-term statistics' "state" field (the
last-reported raw sensor value per hour), never "sum" (HA's own
calculated/reset-corrected running total) — see _fetch_long_term_readings.
The platform strictly separates raw measurements (meter_readings) from
calculated/derived values (the usage table, see materialize_usage() in
app/jobs.py); writing an HA-calculated value into meter_readings would
undermine that separation, even though it looks like a regular meter
reading in shape.

Idempotent on the platform side: meter_readings has UNIQUE (meter_id, ts) and
the insert uses ON CONFLICT DO NOTHING (see schema.sql/app/jobs.py) — running
this action again (or with overlapping time ranges) therefore does not cause
duplicates."""
from __future__ import annotations

import logging
from datetime import datetime, timezone

from homeassistant.components.recorder import get_instance
from homeassistant.components.recorder.statistics import (
    list_statistic_ids,
    statistics_during_period,
)
from homeassistant.core import HomeAssistant

from .plugin_base import Reading
from .queue import ReadingQueue

log = logging.getLogger(__name__)

# Long-term statistics start at the first data point HA has for this
# entity — a generous lower bound here is a cheap query (these are already
# pre-aggregated hourly rows) and avoids having to figure out ourselves when
# an entity first got long-term stats.
_LONG_TERM_START = datetime(2000, 1, 1, tzinfo=timezone.utc)


def _store_chunk(queue: ReadingQueue, readings: list[Reading]) -> None:
    # One transaction for the whole chunk instead of one commit per reading —
    # with months/years of long-term stats this can be tens of thousands of
    # rows, and per-row commits kept the sqlite file busy long enough to
    # make the concurrent flush loop (ws_client.py) fail with
    # "database is locked".
    queue.store_readings([
        (r.device_id, r.metric, r.value, r.unit, r.direction, r.source,
         r.timestamp.isoformat(), r.device_class, r.friendly_name)
        for r in readings
    ])


def _entities_with_long_term_stats(hass: HomeAssistant, entity_ids: list[str]) -> set[str]:
    """Returns the subset of entity_ids that actually have long-term
    statistics with a 'sum' (i.e. usable as a cumulative meter reading) —
    not every total/total_increasing sensor has stats yet (e.g. just added,
    hasn't had its first hourly cycle yet), and entities without
    state_class total/total_increasing (e.g. instantaneous power) never
    have a 'sum' at all.

    list_statistic_ids doesn't allow statistic_type in combination with
    statistic_ids (ValueError: "mutually exclusive") — so instead we fetch
    all metadata for entity_ids here and filter on has_sum ourselves,
    rather than passing statistic_type="sum"."""
    if not entity_ids:
        return set()
    stats = list_statistic_ids(hass, statistic_ids=set(entity_ids))
    return {s["statistic_id"] for s in stats if s.get("has_sum")}


def _fetch_long_term_readings(
    hass: HomeAssistant, device_id: str, source: str, entity_ids: list[str],
) -> list[Reading]:
    """Fetches all available long-term statistics for entity_ids (no
    chunking needed — even years of hourly aggregates is a light query) and
    converts each bucket into a Reading.

    Uses only bucket["state"] (the last-reported raw sensor value in that
    period) — deliberately NOT bucket["sum"]: "sum" is a running total
    calculated/corrected by HA itself (which compensates for detected meter
    resets and can therefore deviate from the actual meter reading).
    meter_readings is exclusively for raw meter readings; calculated/derived
    values belong in the usage table (see materialize_usage() in
    app/jobs.py), not here. If "state" is missing for a bucket, we skip it —
    better a gap in the history than a calculated value posing as a raw
    measurement.

    device_class/unit/friendly_name come from the entity's current
    attributes — for a given entity_id these are stable over time in
    practice, just like in the live state_changed route in discovery.py."""
    if not entity_ids:
        return []

    stats = statistics_during_period(
        hass, _LONG_TERM_START, datetime.now(timezone.utc),
        statistic_ids=set(entity_ids), period="hour", units=None, types={"state"},
    )

    readings: list[Reading] = []
    for entity_id, buckets in stats.items():
        state = hass.states.get(entity_id)
        device_class = state.attributes.get("device_class") if state else None
        unit = state.attributes.get("unit_of_measurement") or "" if state else ""
        friendly_name = (state.attributes.get("friendly_name") or entity_id) if state else entity_id

        for bucket in buckets:
            value = bucket.get("state")
            if value is None:
                continue
            # statistics_during_period returns "start" as a unix timestamp
            # (float, epoch seconds), not a datetime — unlike
            # get_significant_states' state.last_changed above.
            start = bucket["start"]
            timestamp = start if isinstance(start, datetime) else datetime.fromtimestamp(start, tz=timezone.utc)
            readings.append(Reading(
                device_id=device_id, metric=entity_id, value=float(value),
                unit=unit, timestamp=timestamp, source=source, direction="import",
                device_class=device_class, friendly_name=friendly_name,
            ))
    return readings


async def async_backfill_history(
    hass: HomeAssistant,
    queue: ReadingQueue,
    device_id: str,
    source: str,
    entity_ids: list[str],
) -> int:
    """Backfills the long-term history of `entity_ids` (energy/gas/water
    meters — see module docstring) and writes everything to the local
    queue. Returns the total number of readings written. Faster than a
    day-chunk approach because long-term statistics are already
    pre-aggregated rows — no separate progress reporting needed, this
    usually takes at most a few seconds."""
    if not entity_ids:
        return 0

    recorder = get_instance(hass)

    long_term_ids = await recorder.async_add_executor_job(
        _entities_with_long_term_stats, hass, entity_ids,
    )
    if not long_term_ids:
        return 0

    readings = await recorder.async_add_executor_job(
        _fetch_long_term_readings, hass, device_id, source, sorted(long_term_ids),
    )
    if not readings:
        return 0

    await hass.async_add_executor_job(_store_chunk, queue, readings)
    return len(readings)
