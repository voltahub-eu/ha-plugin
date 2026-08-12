"""Coordinator voor dynamische stroom-/gasprijzen — haalt periodiek GET
/agent/prices op (zelfde agent-token als de rest van deze integratie)."""
from __future__ import annotations

import logging
from datetime import timedelta

import aiohttp

from homeassistant.core import HomeAssistant
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator

from .const import PLATFORM_API_URL

log = logging.getLogger(__name__)

# Elektriciteitsprijzen zijn kwartierprijzen — elke 15 min is vaak genoeg
# om "huidig kwartier" bij te houden zonder de server onnodig te belasten.
PRICE_UPDATE_INTERVAL = timedelta(minutes=15)


class PriceCoordinator(DataUpdateCoordinator):
    def __init__(self, hass: HomeAssistant, token: str) -> None:
        super().__init__(hass, log, name="mijnthuisdata_agent_prices", update_interval=PRICE_UPDATE_INTERVAL)
        self._token = token
        # "market" of "all_in" — bepaalt welk prijsveld de sensoren tonen (zie
        # sensor.py). Wordt gezet door de switch-entiteit (switch.py) en anders
        # bij opstarten hersteld uit de laatst bekende switch-stand (RestoreEntity).
        self.variant: str = "all_in"

    async def _async_update_data(self) -> dict | None:
        session = async_get_clientsession(self.hass)
        try:
            async with session.get(
                f"{PLATFORM_API_URL}/agent/prices",
                headers={"X-Api-Key": self._token},
                timeout=aiohttp.ClientTimeout(total=15),
            ) as resp:
                if resp.status == 200:
                    return await resp.json()
                log.warning("Prijzen ophalen mislukt (status %s)", resp.status)
                return self.data
        except Exception as e:
            log.warning("Prijzen ophalen mislukt: %s", e)
            return self.data
