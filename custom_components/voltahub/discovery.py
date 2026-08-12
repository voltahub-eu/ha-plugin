"""Automatic detection of already-installed HA integrations that can supply
the same physical devices (e.g. HA's official HomeWizard integration for a
HomeWizard P1/water meter), plus event-driven reading of the entities found
by discovery.

No entity picker in HA: the agent groups entities per physical HA device,
matches that device to the correct integration_id (P1 meter vs. water meter
— both live under the same "homewizard" domain but are different HA
devices) based on which measurements it turns out to have, and reports all
numeric entities of that device (buttons, switches and non-numeric labels
drop out automatically). On the platform, the customer only chooses "poll
directly" vs. "via the HA plugin" — with the latter, ALL found entities of
that device are automatically linked, no separate selection per sensor."""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Awaitable, Callable

from homeassistant.core import Event, HomeAssistant, callback
from homeassistant.helpers import entity_registry as er

from .const import DISCOVERY_HA_PLATFORMS
from .plugin_base import Reading

log = logging.getLogger(__name__)

# Which device_class(es) "typify" an HA device as a particular integration —
# matching on the actual measurements the device turns out to have is more
# reliable than guessing from model name/product name text (which can vary
# by language/HA version/user customization). Gas belongs to the P1 meter
# (same physical connection/port), but HomeWizard's integration often
# models that as its own "virtual" HA device without its own power sensor —
# hence power AND gas both typify homewizard_p1.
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
        # Key is (customer_integration_id, entity_id), not just entity_id —
        # otherwise a second sub-integration that (accidentally or during
        # testing) uses the same physical HA entities would silently
        # overwrite the first one's registration, which would then never
        # receive updates again.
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
        """All numeric entities (numeric value + unit) within the given
        platform domains, grouped by HA device_id. No curated device_class
        allowlist — non-numeric entities (tariff labels, buttons, switches,
        diagnostic text sensors) drop out automatically because their state
        can't be converted to a number; whatever the backend can't classify
        is already safely ignored there anyway (see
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
        # Devices that don't themselves have an entity of a typifying
        # device_class don't belong to this integration_id (e.g. the water
        # meter has no "power"/"gas" entity, so it's never picked up as a P1
        # meter). Multiple matched devices are merged — HomeWizard often
        # models gas as a separate "virtual" device without its own power
        # sensor, so power+gas belong together under homewizard_p1 even
        # though they are two separate HA devices.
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
        """Subscribes to state_changed for all chosen entities (automatically
        ALL recognized entities of the matched HA device, see
        report_all/_find_entities_for). Passes entity_id + device_class +
        display name straight through (metric=entity_id) instead of trying
        to translate these into the fixed homewizard_p1 field names.
        `source` stays the real integration_id (e.g. "homewizard_p1") — do
        not bend it into a generic name, otherwise the backend loses the
        link to the sub-integration (home resolution/meter name flow
        through integration_id + slug, see
        app/integrations/router.py::_resolve_location_id). The backend
        recognizes from the presence of device_class that this is a generic
        reading to be normalized rather than a raw device poll, and then
        applies a device_class/unit-based path (same principle as the
        existing Home Assistant link in ha_sync.py) instead of the
        HomeWizard-specific translation table. `cid`
        (customer_integration_id) is needed to keep the subscription
        registry separate per sub-integration — two sub-integrations can
        point to the same physical HA entities (e.g. during testing)
        without overwriting each other's subscription."""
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
            # Send the current value along immediately instead of waiting for
            # the next change — a slowly changing counter (e.g. an off-peak
            # tariff counter that can stay the same for days) would otherwise
            # never produce a state_changed event and thus never come in.
            # Collected and passed on in a single batch (instead of a
            # separate background task per entity) to prevent a race
            # condition in sensor entity creation — multiple concurrent
            # ingest_readings() calls for the same coordinator could overlap,
            # causing HA to try to create the same sensor twice ("does not
            # generate unique IDs").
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
