"""Diagnostics export for Voltahub Agent — Settings -> Devices & services ->
Voltahub Agent -> three dots -> "Download diagnostics". Useful for
support/troubleshooting without anyone having to manually search through
logs. The device token is never included; local IP addresses (host) are
also redacted, in line with HA's diagnostics guidelines to not
unnecessarily share network details."""
from __future__ import annotations

from typing import Any

from homeassistant.components.diagnostics import async_redact_data
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant

from .const import CONF_AGENT_TOKEN, DOMAIN

TO_REDACT = {CONF_AGENT_TOKEN, "host"}


async def async_get_config_entry_diagnostics(hass: HomeAssistant, entry: ConfigEntry) -> dict[str, Any]:
    entry_data = hass.data[DOMAIN][entry.entry_id]
    ws_client = entry_data["ws_client"]
    queue = entry_data["queue"]

    backlog = await hass.async_add_executor_job(queue.count_unsynced)

    coordinators = []
    for coord in entry_data["coordinators"].values():
        coordinators.append({
            "integration_id": coord.integration_id,
            "integration_name": coord.integration_name,
            "instance_label": coord.instance_label,
            "source_mode": coord.source_mode,
            "host": coord.host,
            "subscribed_entity_count": len(coord.subscribed_entity_ids),
            "known_metrics": list((coord.data or {}).keys()),
            "last_reading_at": coord.last_reading_at.isoformat() if coord.last_reading_at else None,
            "last_error": coord.last_error,
        })

    return {
        "config_entry_data": async_redact_data(dict(entry.data), TO_REDACT),
        "options": dict(entry.options),
        "connection": {
            "authenticated": ws_client.authenticated,
            "auth_error": ws_client.auth_error,
            "disconnected_since": ws_client.disconnected_since.isoformat() if ws_client.disconnected_since else None,
            "last_sync_at": ws_client.last_sync_at.isoformat() if ws_client.last_sync_at else None,
            "flush_interval_s": ws_client.flush_interval_s,
            "device_id": ws_client.device_id,
        },
        "queue_backlog": backlog,
        "coordinators": async_redact_data(coordinators, TO_REDACT),
    }
