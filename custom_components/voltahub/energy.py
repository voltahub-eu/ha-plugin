"""HA's energy platform hook: makes the PV forecast (total across all
PV strings) available as a choice under Settings -> Energy Dashboard ->
Solar Panels -> Forecasted production. Separate from sensor.py: this is not
a sensor entity but a dedicated HA hook (async_get_solar_forecast), which HA
automatically picks up based on this filename within the domain."""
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
            # HA's forecast_solar format expects Wh per timestamp (no fixed
            # bucket size) — quarter-hour values (kWh) are therefore
            # converted to Wh without further aggregating into full hours.
            ts = datetime.fromisoformat(q["ts"]).isoformat()
            wh_hours[ts] = round(q["production_kwh"] * 1000, 1)

    if not wh_hours:
        return None

    return {"wh_hours": wh_hours}
