"""Agent-wide status sensor: whether the WS connection to the platform is
active. Belongs to the agent itself (one device, separate from the
sub-integrations), so you can see at a glance in HA whether the link with
Voltahub is still alive, without needing to check the platform."""
from __future__ import annotations

from homeassistant.components.binary_sensor import BinarySensorDeviceClass, BinarySensorEntity
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity import DeviceInfo
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from .const import DOMAIN
from .ws_client import VoltahubAgentWsClient


def agent_device_info(entry: ConfigEntry) -> DeviceInfo:
    """Shared with sensor.py/button.py — the device representing the agent
    itself (separate from the per-sub-integration devices in sensor.py).
    Name deliberately "_Agent" instead of "Voltahub Agent" — HA sorts
    devices on the integration page alphabetically by name and offers no
    other way to control the order; the leading underscore character sorts
    (under locale-aware sorting, as most UIs do) before letters, so this
    device always stays at the top."""
    return DeviceInfo(
        identifiers={(DOMAIN, entry.entry_id)},
        name="_Agent",
        manufacturer="Voltahub",
    )


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry, async_add_entities: AddEntitiesCallback) -> None:
    entry_data = hass.data[DOMAIN][entry.entry_id]
    async_add_entities([VoltahubAgentConnectionSensor(entry, entry_data["ws_client"])])


class VoltahubAgentConnectionSensor(BinarySensorEntity):
    _attr_has_entity_name = True
    _attr_name = "Connection"
    _attr_device_class = BinarySensorDeviceClass.CONNECTIVITY
    _attr_should_poll = True

    def __init__(self, entry: ConfigEntry, ws_client: VoltahubAgentWsClient) -> None:
        self._ws_client = ws_client
        self._attr_unique_id = f"{entry.entry_id}_connection"
        self._attr_device_info = agent_device_info(entry)

    @property
    def is_on(self) -> bool:
        return self._ws_client.authenticated
