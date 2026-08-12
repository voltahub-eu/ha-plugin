"""Agent-brede statussensor: is de WS-verbinding met het platform actief.
Hoort bij de agent zelf (één device, los van de sub-integraties), zodat je
in HA in één oogopslag ziet of de koppeling met MijnThuisData nog leeft,
zonder naar het platform te hoeven."""
from __future__ import annotations

from homeassistant.components.binary_sensor import BinarySensorDeviceClass, BinarySensorEntity
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity import DeviceInfo
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from .const import DOMAIN
from .ws_client import MijnThuisDataAgentWsClient


def agent_device_info(entry: ConfigEntry) -> DeviceInfo:
    """Gedeeld met sensor.py/button.py — het apparaat dat de agent zelf
    voorstelt (los van de per-sub-integratie apparaten van sensor.py).
    Naam bewust "_Agent" i.p.v. "MijnThuisData Agent" — HA sorteert
    apparaten op de integratiepagina alfabetisch op naam en biedt geen
    andere manier om de volgorde te bepalen; het voorloop-underscore-teken
    sorteert (bij locale-bewuste sortering, zoals de meeste UI's doen) vóór
    letters, zodat dit apparaat altijd bovenaan blijft staan."""
    return DeviceInfo(
        identifiers={(DOMAIN, entry.entry_id)},
        name="_Agent",
        manufacturer="MijnThuisData",
    )


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry, async_add_entities: AddEntitiesCallback) -> None:
    entry_data = hass.data[DOMAIN][entry.entry_id]
    async_add_entities([MijnThuisDataAgentConnectionSensor(entry, entry_data["ws_client"])])


class MijnThuisDataAgentConnectionSensor(BinarySensorEntity):
    _attr_has_entity_name = True
    _attr_name = "Verbinding"
    _attr_device_class = BinarySensorDeviceClass.CONNECTIVITY
    _attr_should_poll = True

    def __init__(self, entry: ConfigEntry, ws_client: MijnThuisDataAgentWsClient) -> None:
        self._ws_client = ws_client
        self._attr_unique_id = f"{entry.entry_id}_connection"
        self._attr_device_info = agent_device_info(entry)

    @property
    def is_on(self) -> bool:
        return self._ws_client.authenticated
