"""Eén schakelaar om te bepalen welke prijsvariant de prijssensoren tonen —
aan = All-in (wat je echt betaalt), uit = Marktprijs (kaal, geen belasting/
btw/opslag). Bewust géén losse aparte sensoren per variant (zie sensor.py):
de klant kiest hier live wat 'ie wil zien, i.p.v. dubbele sensoren te krijgen
waarvan hij er maar één gebruikt."""
from __future__ import annotations

from homeassistant.components.switch import SwitchEntity
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.restore_state import RestoreEntity

from .binary_sensor import agent_device_info
from .const import DOMAIN
from .price_forecast import PriceCoordinator


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry, async_add_entities: AddEntitiesCallback) -> None:
    entry_data = hass.data[DOMAIN][entry.entry_id]
    if entry_data.get("price_sensors_enabled", True):
        async_add_entities([MijnThuisDataAgentPriceVariantSwitch(entry_data["price_coordinator"], entry)])


class MijnThuisDataAgentPriceVariantSwitch(SwitchEntity, RestoreEntity):
    _attr_has_entity_name = True
    _attr_name = "All-in prijzen"
    _attr_icon = "mdi:currency-eur"

    def __init__(self, coordinator: PriceCoordinator, entry: ConfigEntry) -> None:
        self._coordinator = coordinator
        self._attr_unique_id = f"{entry.entry_id}_price_variant_all_in"
        self._attr_device_info = agent_device_info(entry)

    async def async_added_to_hass(self) -> None:
        await super().async_added_to_hass()
        last_state = await self.async_get_last_state()
        # Standaard All-in (aan) als er nog geen eerdere stand bekend is —
        # zelfde default als coordinator.variant zelf.
        self._coordinator.variant = "market" if last_state and last_state.state == "off" else "all_in"

    @property
    def is_on(self) -> bool:
        return self._coordinator.variant == "all_in"

    async def async_turn_on(self, **kwargs) -> None:
        self._coordinator.variant = "all_in"
        self.async_write_ha_state()
        self._coordinator.async_update_listeners()

    async def async_turn_off(self, **kwargs) -> None:
        self._coordinator.variant = "market"
        self.async_write_ha_state()
        self._coordinator.async_update_listeners()
