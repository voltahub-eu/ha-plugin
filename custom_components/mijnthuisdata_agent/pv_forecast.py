"""Coordinator voor PV-forecast — haalt periodiek GET /agent/forecast op
(zelfde agent-token als de rest van deze integratie, geen apart API-sleutel
nodig) en levert per-string + gesommeerd totaal, gebruikt door zowel
sensor.py (per-string sensoren) als energy.py (Energiedashboard-forecast)."""
from __future__ import annotations

import logging
from datetime import timedelta

import aiohttp

from homeassistant.core import HomeAssistant
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator

from .const import PLATFORM_API_URL

log = logging.getLogger(__name__)

PV_FORECAST_UPDATE_INTERVAL = timedelta(minutes=15)


class PvForecastCoordinator(DataUpdateCoordinator):
    """Haalt vandaag + morgen PV-forecast op (per string + totaal)."""

    def __init__(self, hass: HomeAssistant, token: str) -> None:
        super().__init__(hass, log, name="mijnthuisdata_agent_pv_forecast", update_interval=PV_FORECAST_UPDATE_INTERVAL)
        self._token = token

    async def _async_update_data(self) -> dict:
        session = async_get_clientsession(self.hass)
        today = await self._fetch(session, None)
        tomorrow = await self._fetch(session, _tomorrow_str())
        return {"today": today, "tomorrow": tomorrow}

    async def _fetch(self, session: aiohttp.ClientSession, date_str: str | None) -> dict | None:
        params = {"date": date_str} if date_str else {}
        try:
            async with session.get(
                f"{PLATFORM_API_URL}/agent/forecast",
                params=params,
                headers={"X-Api-Key": self._token},
                timeout=aiohttp.ClientTimeout(total=15),
            ) as resp:
                if resp.status == 200:
                    return await resp.json()
                log.warning("PV-forecast ophalen mislukt (status %s)", resp.status)
                return None
        except Exception as e:
            log.warning("PV-forecast ophalen mislukt: %s", e)
            return None


def _tomorrow_str() -> str:
    from datetime import date, timedelta as td
    return str(date.today() + td(days=1))
