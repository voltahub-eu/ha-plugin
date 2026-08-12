"""Enphase IQ Gateway (Envoy) device_poll source — local polling via the Envoy's
own REST API with a JWT token fetched from the Enphase Enlighten cloud.
Near-verbatim port of mtd-agent/plugins/enphase/plugin.py and
app/integrations/enphase.py, with two differences: aiohttp instead of
requests/urllib, and the token is cached in the supplied `cache` dict instead
of the backend DB — the HA agent has no database of its own, so caching is
only in-memory for the duration of the coordinator (after an HA restart it
logs in to Enlighten again)."""
from __future__ import annotations

import base64
import json
import time
from datetime import datetime, timezone

import aiohttp

from .plugin_base import Reading

INTEGRATION_ID = "enphase"

_ENLIGHTEN_LOGIN_URL = "https://enlighten.enphaseenergy.com/login/login.json"
_ENLIGHTEN_TOKEN_URL = "https://entrez.enphaseenergy.com/tokens"
_TOKEN_REFRESH_MARGIN_S = 3600

# Enlighten rejects the default aiohttp/Home Assistant User-Agent with 406
# Not Acceptable — the backend (urllib) and the Pi agent (requests) do work
# with it, so a generic browser-like value is sent to get the same behavior
# as those two already-working variants.
_ENLIGHTEN_HEADERS = {
    "Accept": "application/json",
    "User-Agent": "Mozilla/5.0 (compatible; VoltahubAgent/1.0)",
}


def _normalize_host(host: str | None) -> str | None:
    if host and "://" not in host:
        return f"https://{host}"
    return host


def _jwt_exp(token: str) -> float:
    try:
        payload_b64 = token.split(".")[1]
        payload_b64 += "=" * (-len(payload_b64) % 4)
        payload = json.loads(base64.urlsafe_b64decode(payload_b64))
        return float(payload.get("exp", 0))
    except Exception:
        return 0


async def _get_token(session: aiohttp.ClientSession, config: dict) -> str:
    """Log in to the Enphase Enlighten cloud and fetch a JWT token for the
    local Envoy API. Same two-step flow as app/integrations/enphase.py."""
    async with session.post(
        _ENLIGHTEN_LOGIN_URL,
        json={"user": {"email": config.get("username"), "password": config.get("password")}},
        headers=_ENLIGHTEN_HEADERS,
        timeout=aiohttp.ClientTimeout(total=10),
    ) as resp:
        resp.raise_for_status()
        login_data = await resp.json()
    session_id = login_data.get("session_id")
    if not session_id:
        raise RuntimeError("Enlighten login failed: no session_id received")

    async with session.post(
        _ENLIGHTEN_TOKEN_URL,
        json={"session_id": session_id, "serial_num": config.get("serial"), "username": config.get("username")},
        headers=_ENLIGHTEN_HEADERS,
        timeout=aiohttp.ClientTimeout(total=10),
    ) as resp:
        resp.raise_for_status()
        token = (await resp.text()).strip()
    if not token:
        raise RuntimeError("Fetching Enlighten token failed: empty response")
    return token


async def _valid_token(session: aiohttp.ClientSession, config: dict, cache: dict) -> str:
    token = cache.get("token")
    exp = cache.get("token_exp", 0)
    if not token or exp - time.time() < _TOKEN_REFRESH_MARGIN_S:
        token = await _get_token(session, config)
        cache["token"] = token
        cache["token_exp"] = _jwt_exp(token)
    return token


async def _get_json(session: aiohttp.ClientSession, url: str, token: str):
    # Envoy uses a self-signed HTTPS certificate.
    async with session.get(
        url, headers={"Authorization": f"Bearer {token}"},
        timeout=aiohttp.ClientTimeout(total=10), ssl=False,
    ) as resp:
        resp.raise_for_status()
        return await resp.json()


async def collect_enphase(session: aiohttp.ClientSession, device_id: str, host: str,
                           config: dict | None = None, cache: dict | None = None) -> list[Reading]:
    config = config or {}
    if cache is None:
        cache = {}
    host = _normalize_host(host)
    if not host:
        raise RuntimeError("No host configured for Enphase")
    if not all([config.get("username"), config.get("password"), config.get("serial")]):
        raise RuntimeError("Username, password and serial number are required for Enphase")

    try:
        token = await _valid_token(session, config, cache)
        data = await _get_json(session, f"{host}/api/v1/production", token)
    except Exception:
        # The Envoy may have rejected the token while it still looked valid
        # locally — force a fresh login on the next poll.
        cache.pop("token", None)
        cache.pop("token_exp", None)
        raise

    if not isinstance(data, dict):
        raise RuntimeError(f"Unexpected response from Envoy: {data}")

    # The three endpoints below are not available on every Envoy firmware
    # (particularly older firmware < 7.x) — a failure here is therefore not
    # a hard error, same tolerance as the existing portforward/Pi variants.
    try:
        production = await _get_json(session, f"{host}/production.json", token)
        inv = next((p for p in production.get("production", []) if p.get("type") == "inverters"), None)
        data["inverters_active"] = inv.get("activeCount") if inv else None
    except Exception:
        pass

    energy_by_serial: dict[str, dict] = {}
    try:
        raw = await _get_json(session, f"{host}/ivp/pdm/device_data", token)
        for key, device in raw.items():
            if key in ("deviceCount", "deviceDataLimit") or not isinstance(device, dict):
                continue
            if device.get("devName") != "pcu" or not device.get("active", True):
                continue
            serial = device.get("sn")
            channels = device.get("channels")
            if not serial or not channels:
                continue
            channel = channels[0]
            joules = (channel.get("lifetime") or {}).get("joulesProduced")
            today_wh = (channel.get("wattHours") or {}).get("today")
            energy_by_serial[serial] = {
                "lifetime_kwh": round(joules / 3600 / 1000, 3) if joules is not None else None,
                "today_kwh": round(today_wh / 1000, 3) if today_wh is not None else None,
            }
    except Exception:
        pass

    inverters: list[dict] = []
    try:
        raw_inverters = await _get_json(session, f"{host}/api/v1/production/inverters", token)
        inverters = [
            {"serial": inv.get("serialNumber"), "watts": inv.get("lastReportWatts"),
             **energy_by_serial.get(inv.get("serialNumber"), {})}
            for inv in raw_inverters
            if inv.get("serialNumber") and inv.get("lastReportWatts") is not None
        ]
    except Exception:
        pass

    timestamp = datetime.now(timezone.utc)
    readings = [
        Reading(device_id=device_id, metric=key, value=value, unit="",
                timestamp=timestamp, source=INTEGRATION_ID, direction="production")
        for key, value in data.items()
        if isinstance(value, (int, float))
    ]
    for inv in inverters:
        serial = inv.get("serial")
        if not serial:
            continue
        for suffix in ("watts", "lifetime_kwh", "today_kwh"):
            value = inv.get(suffix)
            if value is not None:
                readings.append(Reading(
                    device_id=device_id, metric=f"inverter.{serial}.{suffix}", value=value,
                    unit="", timestamp=timestamp, source=INTEGRATION_ID, direction="production",
                ))
    return readings


async def test_connection_enphase(session: aiohttp.ClientSession, config: dict) -> dict:
    host = _normalize_host(config.get("host"))
    if not all([host, config.get("username"), config.get("password"), config.get("serial")]):
        raise ValueError("Address, username, password and serial number are required")
    token = await _get_token(session, config)
    data = await _get_json(session, f"{host}/api/v1/production", token)
    return {
        "Total generation": f"{round(data.get('wattHoursLifetime', 0) / 1000, 1)} kWh",
        "Current power": f"{data.get('wattsNow', 0)} W",
        "Generation today": f"{round(data.get('wattHoursToday', 0) / 1000, 2)} kWh",
    }
