"""Coordinator for dynamic electricity/gas prices — periodically fetches GET
/agent/prices (same agent token as the rest of this integration)."""
from __future__ import annotations

import logging
from datetime import timedelta

import aiohttp

from homeassistant.core import HomeAssistant
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator

from .const import PLATFORM_API_URL

log = logging.getLogger(__name__)

# Electricity prices are quarter-hour prices — every 15 min is often enough
# to keep "current quarter-hour" up to date without unnecessarily loading the server.
PRICE_UPDATE_INTERVAL = timedelta(minutes=15)


class PriceCoordinator(DataUpdateCoordinator):
    def __init__(self, hass: HomeAssistant, token: str) -> None:
        super().__init__(hass, log, name="voltahub_agent_prices", update_interval=PRICE_UPDATE_INTERVAL)
        self._token = token
        # "market" or "all_in" — determines which price field the sensors show (see
        # sensor.py). Set by the switch entity (switch.py), otherwise restored
        # on startup from the last known switch state (RestoreEntity).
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
                log.warning("Fetching prices failed (status %s)", resp.status)
                return self.data
        except Exception as e:
            log.warning("Fetching prices failed: %s", e)
            return self.data
