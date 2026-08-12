"""Config flow voor MijnThuisData Agent. Eén stap: token plakken en
valideren. Geen entity-picker hier — source_mode en (indien van toepassing)
entity_id komen later binnen via de platform-gestuurde configpush (zie
discovery.py / __init__.py::_apply_config). Alleen wanneer het platform voor
een sub-integratie device_poll teruggeeft, vraagt de OptionsFlow alsnog om
het host/IP-adres — dat is de enige plek waar de HA-gebruiker device-
specifieke invoer geeft."""
from __future__ import annotations

import aiohttp
import voluptuous as vol

from homeassistant import config_entries
from homeassistant.core import callback
from homeassistant.helpers.aiohttp_client import async_get_clientsession

from .const import CONF_AGENT_TOKEN, CONF_DEVICE_ID, CONF_HOST_OVERRIDES, DOMAIN, PLATFORM_API_URL
from .ws_client import is_valid_token, normalize_token


async def _validate_token(hass, token: str) -> tuple[str | None, str | None]:
    """Valideert mtd_agent_... token via GET /agent/config. Geeft
    (error, device_id) terug — error is None bij succes."""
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
    except aiohttp.ClientConnectorError:
        return "cannot_connect", None
    except Exception:
        return "cannot_connect", None

    return None, payload.get("device_id")


class MijnThuisDataAgentConfigFlow(config_entries.ConfigFlow, domain=DOMAIN):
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
                    title="MijnThuisData Agent",
                    data={CONF_AGENT_TOKEN: token, CONF_DEVICE_ID: device_id},
                )

        schema = vol.Schema({vol.Required(CONF_AGENT_TOKEN): str})
        return self.async_show_form(step_id="user", data_schema=schema, errors=errors)

    @staticmethod
    @callback
    def async_get_options_flow(config_entry):
        return MijnThuisDataAgentOptionsFlow()


class MijnThuisDataAgentOptionsFlow(config_entries.OptionsFlow):
    """Alleen voor het herplakken van een gerouleerd token en (indien nodig)
    handmatige host/IP-overrides per sub-integratie in device_poll-modus —
    die overrides worden bewaard in options en door __init__.py::_apply_config
    gebruikt als de platform-config zelf geen host meestuurt."""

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
        """Toont een host/IP-veld per sub-integratie die het platform op
        device_poll heeft gezet (geen HA-integratie gevonden) en waarvoor nog
        geen host bekend is. Sub-integraties in ha_entity-modus komen hier
        niet in voor — die hebben geen lokaal adres nodig."""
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
