"""HomeWizard P1 device_poll source — near-verbatim port of
mtd-agent/plugins/homewizard_p1/plugin.py, only aiohttp.ClientSession
replaced by HA's shared session (passed in by the caller)."""
from __future__ import annotations

from datetime import datetime, timezone

import aiohttp

from .plugin_base import Reading

INTEGRATION_ID = "homewizard_p1"


def _normalize_host(host: str) -> str:
    if host and "://" not in host:
        return f"http://{host}"
    return host


async def collect_p1(session: aiohttp.ClientSession, device_id: str, host: str,
                      config: dict | None = None, cache: dict | None = None) -> list[Reading]:
    host = _normalize_host(host)
    if not host:
        raise RuntimeError("No host configured for HomeWizard P1")

    async with session.get(f"{host}/api/v1/data", timeout=aiohttp.ClientTimeout(total=10)) as resp:
        resp.raise_for_status()
        data = await resp.json()

    timestamp = datetime.now(timezone.utc)
    return [
        Reading(device_id=device_id, metric=key, value=value, unit="",
                timestamp=timestamp, source=INTEGRATION_ID, direction="import")
        for key, value in data.items()
        if isinstance(value, (int, float))
    ]


async def test_connection_p1(session: aiohttp.ClientSession, host: str) -> dict:
    host = _normalize_host(host)
    if not host:
        raise ValueError("Host is required")
    async with session.get(f"{host}/api", timeout=aiohttp.ClientTimeout(total=5)) as resp:
        resp.raise_for_status()
        info = await resp.json()
        product_type = info.get("product_type")
        if product_type != "HWE-P1":
            raise ValueError(
                f"This address is not a HomeWizard P1 Meter, but '{info.get('product_name') or product_type}' "
                f"({product_type}). Check that you entered the correct device."
            )
    async with session.get(f"{host}/api/v1/data", timeout=aiohttp.ClientTimeout(total=5)) as resp:
        resp.raise_for_status()
        data = await resp.json()
    return {
        "product_name": info.get("product_name"),
        "product_type": info.get("product_type"),
        "serial": info.get("serial"),
        "firmware_version": info.get("firmware_version"),
        "active_power_w": data.get("active_power_w"),
    }
