"""Acties die je vanuit HA zelf kunt uitvoeren zonder naar het platform te
hoeven — spiegelt de "Nu ophalen"-knop en het discovery-vangnet die daar al
bestaan."""
from __future__ import annotations

from homeassistant.components.button import ButtonEntity
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from .binary_sensor import agent_device_info
from .const import DOMAIN, SOURCE_MODE_HA_ENTITY
from .discovery import HaSourceDiscovery
from .sensor import _instance_device_info
from .ws_client import MijnThuisDataAgentWsClient


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry, async_add_entities: AddEntitiesCallback) -> None:
    entry_data = hass.data[DOMAIN][entry.entry_id]
    entities: list = [
        MijnThuisDataAgentFlushButton(entry, entry_data["ws_client"]),
        MijnThuisDataAgentRediscoverButton(entry, entry_data["discovery"]),
    ]
    for coord in entry_data["coordinators"].values():
        # Alleen zinvol bij ha_entity: bij device_poll bestaat er geen
        # geschiedenis van vóór het inschakelen van de koppeling, want we
        # pollen pas zodra die actief is (zie history_sync.py-docstring).
        if coord.source_mode == SOURCE_MODE_HA_ENTITY:
            entities.append(MijnThuisDataAgentHistorySyncButton(coord, entry_data["queue"]))
    async_add_entities(entities)


class MijnThuisDataAgentFlushButton(ButtonEntity):
    _attr_has_entity_name = True
    _attr_name = "Nu synchroniseren"
    _attr_icon = "mdi:cloud-upload"

    def __init__(self, entry: ConfigEntry, ws_client: MijnThuisDataAgentWsClient) -> None:
        self._ws_client = ws_client
        self._attr_unique_id = f"{entry.entry_id}_flush_now"
        self._attr_device_info = agent_device_info(entry)

    async def async_press(self) -> None:
        await self._ws_client.flush_now()


class MijnThuisDataAgentRediscoverButton(ButtonEntity):
    _attr_has_entity_name = True
    _attr_name = "Discovery vernieuwen"
    _attr_icon = "mdi:magnify-scan"

    def __init__(self, entry: ConfigEntry, discovery: HaSourceDiscovery) -> None:
        self._discovery = discovery
        self._attr_unique_id = f"{entry.entry_id}_rediscover"
        self._attr_device_info = agent_device_info(entry)

    async def async_press(self) -> None:
        await self._discovery.report_all()


class MijnThuisDataAgentHistorySyncButton(ButtonEntity):
    """Vult eenmalig de long-term-geschiedenis van deze ha_entity-koppeling
    aan vanuit HA's eigen recorder (zie history_sync.py). Draait op de
    achtergrond; voortgang/resultaat staat als attribuut op de "Status"-
    sensor van deze koppeling (sensor.py)."""
    _attr_has_entity_name = True
    _attr_name = "Geschiedenis synchroniseren"
    _attr_icon = "mdi:history"

    def __init__(self, coordinator, queue) -> None:
        self._coordinator = coordinator
        self._queue = queue
        self._attr_unique_id = f"{coordinator.customer_integration_id}_history_sync"
        self._attr_device_info = _instance_device_info(coordinator)

    async def async_press(self) -> None:
        # Niet awaiten tot de hele backfill klaar is, en async_press() moet
        # direct terugkeren zodat de knop in HA niet blijft "hangen".
        self._coordinator.hass.async_create_task(
            self._coordinator.async_start_backfill(self._queue)
        )
