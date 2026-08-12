"""Config flow for Voltahub Agent. One step: paste and validate the token.
No entity picker here — source_mode and (if applicable) entity_id arrive
later via the platform-driven config push (see discovery.py /
__init__.py::_apply_config). Only when the platform returns device_poll for
a sub-integration does the OptionsFlow still ask for the host/IP address —
that's the only place where the HA user provides device-specific input."""
from __future__ import annotations

import asyncio
import json
import logging

import aiohttp
import voluptuous as vol

from homeassistant import config_entries
from homeassistant.core import callback
from homeassistant.helpers.aiohttp_client import async_get_clientsession

from .const import CONF_AGENT_TOKEN, CONF_DEVICE_ID, CONF_HOST_OVERRIDES, DOMAIN, PLATFORM_API_URL
from .ws_client import is_valid_token, normalize_token

log = logging.getLogger(__name__)


async def _validate_token(hass, token: str) -> tuple[str | None, str | None]:
    """Validates the token via GET /agent/config. Returns (error, device_id)
    — error is None on success. Only errors indicating an unreachable
    platform or a temporary outage are caught as "cannot_connect"; an
    unexpected error (e.g. a programming error) must not silently show the
    same message — it must stay visible in the logs and be passed on to the
    config flow."""
    if not is_valid_token(token):
        return "invalid_token", None

    session = async_get_clientsession(hass)
    try:
        async with session.get(
            f"{PLATFORM_API_URL}/agent/config",
            headers={"X-Api-Key": token},
            timeout=aiohttp.ClientTimeout(total=10),
        ) as resp:
            if resp.status == 401:
                return "invalid_token", None
            if resp.status != 200:
                return "cannot_connect", None
            payload = await resp.json()
    except (aiohttp.ClientConnectorError, aiohttp.ClientOSError, asyncio.TimeoutError):
        return "cannot_connect", None
    except aiohttp.ClientResponseError:
        return "cannot_connect", None
    except json.JSONDecodeError:
        log.error("platform returned invalid JSON on /agent/config")
        return "cannot_connect", None

    return None, payload.get("device_id")


class VoltahubAgentConfigFlow(config_entries.ConfigFlow, domain=DOMAIN):
    VERSION = 1

    async def async_step_user(self, user_input=None):
        errors = {}

        if user_input is not None:
            token = normalize_token(user_input[CONF_AGENT_TOKEN])
            error, device_id = await _validate_token(self.hass, token)
            if error:
                errors[CONF_AGENT_TOKEN] = error
            else:
                await self.async_set_unique_id(device_id)
                self._abort_if_unique_id_configured()
                return self.async_create_entry(
                    title="Voltahub Agent",
                    data={CONF_AGENT_TOKEN: token, CONF_DEVICE_ID: device_id},
                )

        schema = vol.Schema({vol.Required(CONF_AGENT_TOKEN): str})
        return self.async_show_form(step_id="user", data_schema=schema, errors=errors)

    @staticmethod
    @callback
    def async_get_options_flow(config_entry):
        return VoltahubAgentOptionsFlow()


class VoltahubAgentOptionsFlow(config_entries.OptionsFlow):
    """Only for re-pasting a rotated token and (if needed) manual host/IP
    overrides per sub-integration in device_poll mode — those overrides are
    stored in options and used by __init__.py::_apply_config when the
    platform config itself doesn't provide a host."""

    async def async_step_init(self, user_input=None):
        errors = {}
        current_data = self.config_entry.data

        if user_input is not None:
            token = normalize_token(user_input[CONF_AGENT_TOKEN])
            error, device_id = await _validate_token(self.hass, token)
            if error:
                errors[CONF_AGENT_TOKEN] = error
            else:
                self.hass.config_entries.async_update_entry(
                    self.config_entry,
                    data={**current_data, CONF_AGENT_TOKEN: token, CONF_DEVICE_ID: device_id},
                )
                return await self.async_step_hosts()

        schema = vol.Schema({
            vol.Required(CONF_AGENT_TOKEN, default=current_data.get(CONF_AGENT_TOKEN, "")): str,
        })
        return self.async_show_form(step_id="init", data_schema=schema, errors=errors)

    async def async_step_hosts(self, user_input=None):
        """Shows a host/IP field for each sub-integration the platform set to
        device_poll (no HA integration found) and for which no host is known
        yet. Sub-integrations in ha_entity mode don't appear here — they
        don't need a local address."""
        pending = self._pending_device_poll_integrations()
        if not pending:
            return self.async_create_entry(title="", data={})

        if user_input is not None:
            overrides = dict(self.config_entry.options.get(CONF_HOST_OVERRIDES, {}))
            overrides.update({cid: host for cid, host in user_input.items() if host})
            self.hass.config_entries.async_update_entry(
                self.config_entry, options={**self.config_entry.options, CONF_HOST_OVERRIDES: overrides},
            )
            return self.async_create_entry(title="", data={})

        schema = vol.Schema({
            vol.Optional(cid, default=""): str for cid, _label in pending
        })
        return self.async_show_form(step_id="hosts", data_schema=schema)

    def _pending_device_poll_integrations(self) -> list[tuple[str, str]]:
        entry_data = self.hass.data.get(DOMAIN, {}).get(self.config_entry.entry_id)
        if not entry_data:
            return []
        overrides = self.config_entry.options.get(CONF_HOST_OVERRIDES, {})
        return [
            (coord.customer_integration_id, coord.integration_id)
            for coord in entry_data.get("coordinators", {}).values()
            if coord.source_mode == "device_poll" and not coord.host
            and coord.customer_integration_id not in overrides
        ]
