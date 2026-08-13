"""A single switch to determine which price variant the price sensors show —
on = All-in (what you actually pay), off = Market price (bare, no tax/VAT/
markup). Deliberately no separate sensors per variant (see sensor.py): the
customer picks live what they want to see, instead of getting duplicate
sensors of which they only use one."""
from __future__ import annotations

from homeassistant.components.switch import SwitchEntity
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.restore_state import RestoreEntity

from .const import DOMAIN
from .price_forecast import PriceCoordinator
from .sensor import _price_device_info


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry, async_add_entities: AddEntitiesCallback) -> None:
    entry_data = hass.data[DOMAIN][entry.entry_id]
    if entry_data.get("price_sensors_enabled", True):
        async_add_entities([VoltahubAgentPriceVariantSwitch(entry_data["price_coordinator"], entry)])


class VoltahubAgentPriceVariantSwitch(SwitchEntity, RestoreEntity):
    _attr_has_entity_name = True
    _attr_name = "All-in prices"
    _attr_icon = "mdi:currency-eur"

    def __init__(self, coordinator: PriceCoordinator, entry: ConfigEntry) -> None:
        self._coordinator = coordinator
        self._attr_unique_id = f"{entry.entry_id}_price_variant_all_in"
        # Lives on the electricity-prices device rather than the agent-wide
        # device — it's a price-display setting, not an agent setting, even
        # though it also affects the gas-price sensors (there's only one
        # variant setting for both commodities, see PriceCoordinator.variant).
        self._attr_device_info = _price_device_info(entry, "electricity")

    async def async_added_to_hass(self) -> None:
        await super().async_added_to_hass()
        last_state = await self.async_get_last_state()
        # Default to All-in (on) when no previous state is known yet — same
        # default as coordinator.variant itself.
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
