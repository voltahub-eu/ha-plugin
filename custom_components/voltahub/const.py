import os

DOMAIN = "voltahub"

# Optional .env file next to this file (ha_agent/custom_components/
# voltahub/.env) — meant for testing against a local backend during
# development instead of hardcoded production URLs, without burdening the
# config flow with a UI field (the end user should never need to see/change
# that). Same kind of file as mtd-agent/core/env_file.py for the Pi variant,
# only here it's purely read-only when loading the module. No extra
# dependency (python-dotenv) needed for this one simple case.
_ENV_FILE = os.path.join(os.path.dirname(__file__), ".env")


def _load_env_file(path: str) -> dict[str, str]:
    values: dict[str, str] = {}
    if not os.path.exists(path):
        return values
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, value = line.partition("=")
            values[key.strip()] = value.strip().strip('"').strip("'")
    return values


_env = _load_env_file(_ENV_FILE)

PLATFORM_WS_URL = _env.get("PLATFORM_WS_URL", "wss://api.voltahub.eu/agent/ws")
PLATFORM_API_URL = _env.get("PLATFORM_API_URL", "https://api.voltahub.eu")

CONF_AGENT_TOKEN = "agent_token"
CONF_DEVICE_ID = "device_id"
CONF_HOST_OVERRIDES = "host_overrides"  # {customer_integration_id: host} — device_poll only

AGENT_TOKEN_PREFIX = "vh_br_"

# Internal timing constants — same values as mtd-agent/config.py, so both
# agent variants behave the same way towards the platform.
READINGS_FLUSH_INTERVAL_S = 30
HEALTH_FLUSH_INTERVAL_S = 60
WS_RECONNECT_DELAY_S = 10
CONFIG_REFRESH_INTERVAL_S = 900

DEFAULT_POLL_INTERVAL_S = 10

# Sub-integrations supported by this agent variant (v1: HomeWizard, v2: Enphase
# via HA's official enphase_envoy integration — ha_entity source_mode only,
# no own device_poll collector needed, see coordinator.py/discovery.py).
SUPPORTED_INTEGRATION_IDS = {"homewizard_p1", "homewizard_water", "enphase"}

# Source mode per sub-integration, determined by the platform (see discovery.py).
SOURCE_MODE_DEVICE_POLL = "device_poll"
SOURCE_MODE_HA_ENTITY = "ha_entity"

# HA platform domains that can serve as a source for auto-discovery per
# integration_id. Multiple candidates per integration: HA's official
# HomeWizard Energy integration is now called "homewizard", but
# older/custom variants (from before inclusion in HA core) sometimes used
# "homewizard_energy" — accepting both avoids a silent mismatch.
DISCOVERY_HA_PLATFORMS = {
    "homewizard_p1": ("homewizard", "homewizard_energy"),
    "homewizard_water": ("homewizard", "homewizard_energy"),
    # HA's official Enphase Envoy integration ("enphase_envoy") already
    # provides the inverter/gateway entities ready-made — no own collector
    # needed, only ha_entity source_mode (see discovery.py).
    "enphase": ("enphase_envoy",),
}
