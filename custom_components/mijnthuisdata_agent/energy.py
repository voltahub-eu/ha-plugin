"""HA's energy-platform-hook: maakt de PV-forecast (totaal over alle
PV-strings) beschikbaar als keuze bij Instellingen -> Energiedashboard ->
Zonnepanelen -> Voorspelde productie. Los van sensor.py: dit is geen
sensor-entity maar een aparte HA-hook (async_get_solar_forecast), die HA
automatisch oppikt op basis van deze bestandsnaam binnen het domein."""
from __future__ import annotations

from datetime import datetime

from homeassistant.core import HomeAssistant

from .const import DOMAIN


async def async_get_solar_forecast(hass: HomeAssistant, config_entry_id: str) -> dict[str, dict[str, float | int]] | None:
    entry_data = hass.data.get(DOMAIN, {}).get(config_entry_id)
    if not entry_data:
        return None

    coordinator = entry_data.get("pv_forecast_coordinator")
    if coordinator is None or not coordinator.data:
        return None

    wh_hours: dict[str, float] = {}
    for day_key in ("today", "tomorrow"):
        day = coordinator.data.get(day_key)
        if not day:
            continue
        for q in day["total"]["quarters"]:
            # HA's forecast_solar-formaat verwacht Wh per timestamp (geen vaste
            # bucket-grootte) — kwartierwaarden (kWh) worden dus naar Wh
            # omgerekend zonder verder te aggregeren naar hele uren.
            ts = datetime.fromisoformat(q["ts"]).isoformat()
            wh_hours[ts] = round(q["production_kwh"] * 1000, 1)

    if not wh_hours:
        return None

    return {"wh_hours": wh_hours}
