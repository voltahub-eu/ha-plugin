"""Eenmalige terugvul-actie voor ha_entity-koppelingen: leest HA's long-term
statistics van de gevolgde bron-entiteiten uit en zet die om naar Readings,
op dezelfde manier als een live state_changed-event (zie discovery.py).
Alleen zinvol bij ha_entity — bij device_poll bestaat er per definitie geen
geschiedenis van vóór het inschakelen van de koppeling (we pollen pas zodra
de integratie actief is), dus dat pad roept dit bewust nooit aan (zie
coordinator.py/button.py).

Uitsluitend long-term statistics (recorder.statistics.statistics_during_period):
de uur-aggregaten die HA's eigen Energy-dashboard gebruikt, bewaard voor
entiteiten met state_class total/total_increasing (energie/gas/water-meters)
en niet onderhevig aan de raw-recorder-purge (~10 dagen standaard) — dit
haalt dus potentieel maanden/jaren geschiedenis op, zo ver als HA die al
heeft opgebouwd voor die entiteit. Entiteiten zonder long-term stats (bv.
instantane vermogens-sensoren) hebben simpelweg niets om terug te vullen —
raw recorder-history is bewust niet (meer) een fallback hiervoor, want die
reikt toch nooit verder terug dan wat de live polling al binnenhaalt.

Belangrijk: we gebruiken alleen long-term statistics' "state"-veld (de
laatst-gerapporteerde rauwe sensorwaarde per uur), nooit "sum" (HA's eigen
berekende/reset-gecorrigeerde lopende som) — zie _fetch_long_term_readings.
Het platform scheidt rauwe metingen (meter_readings) strikt van berekende/
afgeleide waarden (usage-tabel, zie materialize_usage() in app/jobs.py); een
door HA berekende waarde in meter_readings zetten zou die scheiding
ondermijnen, ook al lijkt-ie qua vorm op een gewone meterstand.

Idempotent aan de platformkant: meter_readings heeft UNIQUE (meter_id, ts) en
de insert gebruikt ON CONFLICT DO NOTHING (zie schema.sql/app/jobs.py) — deze
actie nogmaals uitvoeren (of overlappende tijdvakken) veroorzaakt dus geen
duplicaten."""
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

# Long-term statistics beginnen bij het eerste datapunt dat HA voor deze
# entiteit heeft — een royale ondergrens hier is een goedkope query (het
# zijn al vooraf-geaggregeerde uur-rijen) en voorkomt dat we zelf moeten
# uitzoeken wanneer een entiteit voor het eerst long-term stats kreeg.
_LONG_TERM_START = datetime(2000, 1, 1, tzinfo=timezone.utc)


def _store_chunk(queue: ReadingQueue, readings: list[Reading]) -> None:
    # Eén transactie voor de hele chunk i.p.v. één commit per reading — bij
    # maanden/jaren long-term stats kan dit tienduizenden rijen zijn, en
    # per-rij commits hielden de sqlite-file lang genoeg bezet om de
    # gelijktijdige flush-loop (ws_client.py) op "database is locked" te
    # laten stuklopen.
    queue.store_readings([
        (r.device_id, r.metric, r.value, r.unit, r.direction, r.source,
         r.timestamp.isoformat(), r.device_class, r.friendly_name)
        for r in readings
    ])


def _entities_with_long_term_stats(hass: HomeAssistant, entity_ids: list[str]) -> set[str]:
    """Geeft de subset van entity_ids terug die daadwerkelijk long-term
    statistics mét een 'sum' hebben (dus bruikbaar als cumulatieve
    meterstand) — niet elke total/total_increasing-sensor heeft al stats
    (bv. net toegevoegd, nog geen eerste uur-cyclus gehad), en entiteiten
    zonder state_class total/total_increasing (bv. instantaan vermogen)
    hebben sowieso geen 'sum'.

    list_statistic_ids staat statistic_type niet toe in combinatie met
    statistic_ids (ValueError: "mutually exclusive") — daarom hier alle
    metadata voor entity_ids ophalen en zelf op has_sum filteren, i.p.v.
    statistic_type="sum" mee te geven."""
    if not entity_ids:
        return set()
    stats = list_statistic_ids(hass, statistic_ids=set(entity_ids))
    return {s["statistic_id"] for s in stats if s.get("has_sum")}


def _fetch_long_term_readings(
    hass: HomeAssistant, device_id: str, source: str, entity_ids: list[str],
) -> list[Reading]:
    """Haalt alle beschikbare long-term statistics op voor entity_ids (geen
    chunking nodig — zelfs jaren aan uur-aggregaten is een lichte query) en
    zet elke bucket om naar een Reading.

    Gebruikt uitsluitend bucket["state"] (de laatst-gerapporteerde rauwe
    sensorwaarde in die periode) — bewust NIET bucket["sum"]: "sum" is een
    door HA zelf berekende/gecorrigeerde lopende som (die compenseert voor
    gedetecteerde meter-resets en dus kan afwijken van de daadwerkelijke
    meterstand). meter_readings is uitsluitend voor rauwe meterstanden;
    berekende/afgeleide waarden horen in de usage-tabel thuis (zie
    materialize_usage() in app/jobs.py), niet hier. Ontbreekt "state" voor
    een bucket, dan slaan we die over — liever een gat in de historie dan
    een berekende waarde die zich voordoet als een rauwe meting.

    device_class/unit/friendly_name komen van de entiteit's huidige
    attributen — die zijn voor een gegeven entity_id in de praktijk stabiel
    over tijd, net als bij de live state_changed-route in discovery.py."""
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
            # statistics_during_period geeft "start" als unix-timestamp
            # (float, epoch-seconden) terug, geen datetime — in tegenstelling
            # tot get_significant_states' state.last_changed hierboven.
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
    """Vult de long-term-geschiedenis van `entity_ids` terug (energie/gas/
    water-meters — zie module-docstring) en schrijft alles naar de lokale
    wachtrij. Geeft het totaal aantal weggeschreven readings terug. Sneller
    dan een dag-chunk-aanpak omdat long-term statistics al vooraf-
    geaggregeerde rijen zijn — geen aparte voortgangsrapportage nodig, dit
    duurt doorgaans hooguit enkele seconden."""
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
