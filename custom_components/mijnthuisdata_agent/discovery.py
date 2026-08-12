"""Automatische detectie van al-geïnstalleerde HA-integraties die dezelfde
fysieke apparaten kunnen leveren (bv. HA's officiële HomeWizard-integratie
voor een HomeWizard P1/Watermeter), plus het event-driven uitlezen van de
door discovery gevonden entiteiten.

Geen entity-picker in HA: de agent groepeert entiteiten per fysiek HA-
apparaat, matcht dat apparaat aan de juiste integration_id (P1-meter vs.
watermeter — beide leven onder hetzelfde "homewizard"-domein maar zijn
verschillende HA-apparaten) op basis van welke metingen het blijkt te
hebben, en rapporteert alle numerieke entiteiten van dát apparaat (knoppen,
schakelaars en niet-numerieke labels vallen vanzelf af). De klant kiest op
het platform alleen nog "rechtstreeks pollen" vs. "via de HA-plugin" — bij
de laatste worden automatisch ALLE gevonden entiteiten van dat apparaat
gekoppeld, geen losse selectie per sensor."""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Awaitable, Callable

from homeassistant.core import Event, HomeAssistant, callback
from homeassistant.helpers import entity_registry as er

from .const import DISCOVERY_HA_PLATFORMS
from .plugin_base import Reading

log = logging.getLogger(__name__)

# Welke device_class(es) een HA-apparaat "typeren" als een bepaalde
# integratie — matchen op de daadwerkelijke metingen die het apparaat blijkt
# te hebben is betrouwbaarder dan raden op modelnaam/productnaam-tekst (die
# per taal/HA-versie/gebruiker-aanpassing kan verschillen). Gas hoort bij de
# P1-meter (dezelfde fysieke aansluiting/poort), maar HomeWizard's integratie
# modelleert dat vaak als een eigen "virtueel" HA-apparaat zonder eigen
# power-sensor — vandaar dat power én gas allebei tot homewizard_p1 typeren.
_TYPING_DEVICE_CLASSES: dict[str, tuple[str, ...]] = {
    "homewizard_p1": ("power", "gas"),
    "homewizard_water": ("water",),
    "enphase": ("power", "energy"),
}


class HaSourceDiscovery:
    def __init__(self, hass: HomeAssistant, send_discovery: Callable[..., Awaitable[bool]]) -> None:
        self._hass = hass
        self._send_discovery = send_discovery
        self._unsub_registry_update = None
        # Sleutel is (customer_integration_id, entity_id), niet alleen
        # entity_id — anders overschrijft een tweede sub-integratie die
        # (per ongeluk of tijdens testen) dezelfde fysieke HA-entiteiten
        # gebruikt stilletjes de registratie van de eerste, die dan nooit
        # meer updates krijgt.
        self._entity_unsub: dict[tuple[str, str], Callable[[], None]] = {}

    def start(self) -> None:
        self._unsub_registry_update = self._hass.bus.async_listen(
            "entity_registry_updated", self._on_registry_updated
        )

    def stop(self) -> None:
        if self._unsub_registry_update:
            self._unsub_registry_update()
            self._unsub_registry_update = None
        for unsub in self._entity_unsub.values():
            unsub()
        self._entity_unsub.clear()

    @callback
    def _on_registry_updated(self, event: Event) -> None:
        self._hass.async_create_task(self.report_all())

    def _grouped_entities_by_device(self, platforms: tuple[str, ...]) -> dict[str, list[dict]]:
        """Alle numerieke entiteiten (getalwaarde + eenheid) binnen de gegeven
        platform-domeinen, gegroepeerd per HA device_id. Geen curated
        device_class-allowlist — niet-numerieke entiteiten (tarief-labels,
        knoppen, schakelaars, diagnostische tekstsensoren) vallen vanzelf af
        omdat hun state niet naar een getal om te zetten is; wat de backend
        niet kan classificeren wordt daar sowieso al veilig genegeerd (zie
        app/metering_helpers.py::resolve_type_unit)."""
        registry = er.async_get(self._hass)
        grouped: dict[str, list[dict]] = {}
        for entry in registry.entities.values():
            if entry.platform not in platforms or not entry.device_id:
                continue
            state = self._hass.states.get(entry.entity_id)
            if state is None:
                continue
            unit = state.attributes.get("unit_of_measurement")
            if not unit:
                continue
            try:
                float(state.state)
            except (TypeError, ValueError):
                continue
            device_class = state.attributes.get("device_class") or entry.original_device_class
            grouped.setdefault(entry.device_id, []).append({
                "entity_id": entry.entity_id,
                "device_class": device_class,
                "unit": unit,
                "friendly_name": state.attributes.get("friendly_name") or entry.entity_id,
            })
        return grouped

    def _find_entities_for(self, integration_id: str) -> list[dict]:
        platforms = DISCOVERY_HA_PLATFORMS.get(integration_id)
        typing_classes = _TYPING_DEVICE_CLASSES.get(integration_id)
        if not platforms or not typing_classes:
            return []
        grouped = self._grouped_entities_by_device(platforms)
        # Apparaten die zelf geen entiteit van een typerende device_class
        # hebben, horen niet bij deze integration_id (bv. de watermeter heeft
        # geen "power"/"gas"-entiteit, dus die wordt nooit als P1-meter
        # meegenomen). Meerdere gematchte apparaten worden samengevoegd —
        # HomeWizard modelleert gas vaak als een apart "virtueel" apparaat
        # zonder eigen power-sensor, dus power+gas horen samen bij homewizard_p1
        # ook al zijn het twee losse HA-apparaten.
        result: list[dict] = []
        seen_entity_ids: set[str] = set()
        for entities in grouped.values():
            if not any(e["device_class"] in typing_classes for e in entities):
                continue
            for e in entities:
                if e["entity_id"] not in seen_entity_ids:
                    seen_entity_ids.add(e["entity_id"])
                    result.append(e)
        return result

    async def report_all(self) -> None:
        for integration_id in DISCOVERY_HA_PLATFORMS:
            entities = self._find_entities_for(integration_id)
            await self._send_discovery(
                integration_id=integration_id,
                found_ha_integration=bool(entities),
                entities=[e["entity_id"] for e in entities],
            )

    def subscribe_entities(self, cid: str, device_id: str, source: str, entity_ids: list[str],
                            on_reading: Callable[[Reading], None],
                            on_readings: Callable[[list[Reading]], None]) -> None:
        """Abonneert op state_changed voor alle gekozen entiteiten (automatisch
        álle herkende entiteiten van het gematchte HA-apparaat, zie
        report_all/_find_entities_for). Stuurt entity_id + device_class +
        weergavenaam rechtstreeks door (metric=entity_id) i.p.v. te proberen
        deze te vertalen naar de vaste homewizard_p1-veldnamen. `source`
        blijft de échte integration_id (bv. "homewizard_p1") — niet ombuigen
        naar een generieke naam, anders verliest de backend de koppeling met
        de sub-integratie (woning-resolutie/meternaam lopen via
        integration_id + slug, zie
        app/integrations/router.py::_resolve_location_id). De backend
        herkent aan de aanwezigheid van device_class dat dit een generiek te
        normaliseren reading is i.p.v. een ruwe apparaat-poll, en past dan
        een device_class/unit-gebaseerd pad toe (zelfde principe als de
        bestaande Home Assistant-koppeling in ha_sync.py) in plaats van de
        HomeWizard-specifieke vertaaltabel. `cid` (customer_integration_id)
        is nodig om de abonnementen-registratie per sub-integratie uit elkaar
        te houden — twee sub-integraties kunnen naar dezelfde fysieke
        HA-entiteiten wijzen (bv. tijdens testen) zonder elkaars abonnement
        te overschrijven."""
        self.unsubscribe_entities(cid, entity_ids)

        def _reading_from_state(entity_id: str, state) -> Reading | None:
            if state is None or state.state in ("unknown", "unavailable"):
                return None
            try:
                value = float(state.state)
            except (TypeError, ValueError):
                return None
            return Reading(
                device_id=device_id, metric=entity_id, value=value,
                unit=state.attributes.get("unit_of_measurement") or "",
                timestamp=datetime.now(timezone.utc), source=source,
                direction="import",
                device_class=state.attributes.get("device_class"),
                friendly_name=state.attributes.get("friendly_name"),
            )

        @callback
        def _make_handler(entity_id: str):
            @callback
            def _handle_state_change(event: Event) -> None:
                reading = _reading_from_state(entity_id, event.data.get("new_state"))
                if reading:
                    on_reading(reading)
            return _handle_state_change

        from homeassistant.helpers.event import async_track_state_change_event
        initial_readings: list[Reading] = []
        for entity_id in entity_ids:
            self._entity_unsub[(cid, entity_id)] = async_track_state_change_event(
                self._hass, [entity_id], _make_handler(entity_id)
            )
            # Direct de huidige waarde meesturen i.p.v. te wachten op de
            # eerstvolgende wijziging — een langzaam veranderende teller (bv.
            # een daltarief-teller die dagenlang gelijk kan blijven) zou
            # anders nooit een state_changed-event opleveren en dus nooit
            # binnenkomen. Verzameld en in één batch doorgegeven (i.p.v. per
            # entiteit een losse achtergrondtaak) om een race condition in de
            # sensor-entiteit-aanmaak te voorkomen — meerdere gelijktijdige
            # ingest_readings()-aanroepen voor dezelfde coordinator konden
            # elkaar overlappen, waardoor HA dezelfde sensor twee keer
            # probeerde aan te maken ("does not generate unique IDs").
            initial_reading = _reading_from_state(entity_id, self._hass.states.get(entity_id))
            if initial_reading:
                initial_readings.append(initial_reading)
        if initial_readings:
            on_readings(initial_readings)

    def unsubscribe_entities(self, cid: str, entity_ids: list[str]) -> None:
        for entity_id in entity_ids:
            unsub = self._entity_unsub.pop((cid, entity_id), None)
            if unsub:
                unsub()
