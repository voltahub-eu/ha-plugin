"""HomeWizard Watermeter device_poll-bron — near-verbatim poort van
mtd-agent/plugins/homewizard_water/plugin.py."""
from __future__ import annotations

from datetime import datetime, timezone

import aiohttp

from .plugin_base import Reading

INTEGRATION_ID = "homewizard_water"


def _normalize_host(host: str) -> str:
    if host and "://" not in host:
        return f"http://{host}"
    return host


async def collect_water(session: aiohttp.ClientSession, device_id: str, host: str,
                         config: dict | None = None, cache: dict | None = None) -> list[Reading]:
    host = _normalize_host(host)
    if not host:
        raise RuntimeError("Geen host geconfigureerd voor HomeWizard Watermeter")

    async with session.get(f"{host}/api/v1/data", timeout=aiohttp.ClientTimeout(total=5)) as resp:
        resp.raise_for_status()
        data = await resp.json()

    timestamp = datetime.now(timezone.utc)
    return [
        Reading(device_id=device_id, metric=key, value=value, unit="",
                timestamp=timestamp, source=INTEGRATION_ID, direction="consumption")
        for key, value in data.items()
        if isinstance(value, (int, float))
    ]


async def test_connection_water(session: aiohttp.ClientSession, host: str) -> dict:
    host = _normalize_host(host)
    if not host:
        raise ValueError("Host is verplicht")
    async with session.get(f"{host}/api", timeout=aiohttp.ClientTimeout(total=5)) as resp:
        resp.raise_for_status()
        info = await resp.json()
        product_type = info.get("product_type")
        if product_type != "HWE-WTR":
            raise ValueError(
                f"Dit adres is geen HomeWizard Watermeter, maar '{info.get('product_name') or product_type}' "
                f"({product_type}). Controleer of je het juiste apparaat hebt ingevuld."
            )
    async with session.get(f"{host}/api/v1/data", timeout=aiohttp.ClientTimeout(total=5)) as resp:
        resp.raise_for_status()
        data = await resp.json()
    return {
        "product_name": info.get("product_name"),
        "product_type": info.get("product_type"),
        "serial": info.get("serial"),
        "firmware_version": info.get("firmware_version"),
        "total_liter_m3": data.get("total_liter_m3"),
    }
