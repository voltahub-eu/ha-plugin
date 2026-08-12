"""Actions you can trigger from within HA itself without needing the
platform — mirrors the "Fetch now" button and the discovery safety net that
already exist there."""
from __future__ import annotations

from homeassistant.components.button import ButtonEntity
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from .binary_sensor import agent_device_info
from .const import DOMAIN, SOURCE_MODE_HA_ENTITY
from .discovery import HaSourceDiscovery
from .sensor import _instance_device_info
from .ws_client import VoltahubAgentWsClient


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry, async_add_entities: AddEntitiesCallback) -> None:
    entry_data = hass.data[DOMAIN][entry.entry_id]
    entities: list = [
        VoltahubAgentFlushButton(entry, entry_data["ws_client"]),
        VoltahubAgentRediscoverButton(entry, entry_data["discovery"]),
    ]
    for coord in entry_data["coordinators"].values():
        # Only meaningful for ha_entity: with device_poll there is no
        # history from before the link was enabled, since we only start
        # polling once it's active (see history_sync.py docstring).
        if coord.source_mode == SOURCE_MODE_HA_ENTITY:
            entities.append(VoltahubAgentHistorySyncButton(coord, entry_data["queue"]))
    async_add_entities(entities)


class VoltahubAgentFlushButton(ButtonEntity):
    _attr_has_entity_name = True
    _attr_name = "Sync now"
    _attr_icon = "mdi:cloud-upload"

    def __init__(self, entry: ConfigEntry, ws_client: VoltahubAgentWsClient) -> None:
        self._ws_client = ws_client
        self._attr_unique_id = f"{entry.entry_id}_flush_now"
        self._attr_device_info = agent_device_info(entry)

    async def async_press(self) -> None:
        await self._ws_client.flush_now()


class VoltahubAgentRediscoverButton(ButtonEntity):
    _attr_has_entity_name = True
    _attr_name = "Refresh discovery"
    _attr_icon = "mdi:magnify-scan"

    def __init__(self, entry: ConfigEntry, discovery: HaSourceDiscovery) -> None:
        self._discovery = discovery
        self._attr_unique_id = f"{entry.entry_id}_rediscover"
        self._attr_device_info = agent_device_info(entry)

    async def async_press(self) -> None:
        await self._discovery.report_all()


class VoltahubAgentHistorySyncButton(ButtonEntity):
    """One-time backfill of this ha_entity link's long-term history from
    HA's own recorder (see history_sync.py). Runs in the background;
    progress/result is exposed as an attribute on this link's "Status"
    sensor (sensor.py)."""
    _attr_has_entity_name = True
    _attr_name = "Sync history"
    _attr_icon = "mdi:history"

    def __init__(self, coordinator, queue) -> None:
        self._coordinator = coordinator
        self._queue = queue
        self._attr_unique_id = f"{coordinator.customer_integration_id}_history_sync"
        self._attr_device_info = _instance_device_info(coordinator)

    async def async_press(self) -> None:
        # Don't await until the entire backfill is done — async_press() must
        # return immediately so the button in HA doesn't stay "stuck".
        self._coordinator.hass.async_create_task(
            self._coordinator.async_start_backfill(self._queue)
        )
