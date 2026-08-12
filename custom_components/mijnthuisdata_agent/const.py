import os

DOMAIN = "mijnthuisdata_agent"

# Optioneel .env-bestand naast dit bestand (ha_agent/custom_components/
# mijnthuisdata_agent/.env) — bedoeld om tijdens ontwikkeling tegen een
# lokale backend te testen i.p.v. hardcoded productie-URL's, zonder de
# config flow met een UI-veld te belasten (dat hoort de eindgebruiker nooit
# te hoeven zien/wijzigen). Zelfde soort bestand als mtd-agent/core/
# env_file.py voor de Pi-variant, alleen hier puur read-only bij het laden
# van de module. Geen extra dependency (python-dotenv) nodig voor dit ene
# eenvoudige geval.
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

PLATFORM_WS_URL = _env.get("PLATFORM_WS_URL", "wss://api.mijnthuisdata.nl/agent/ws")
PLATFORM_API_URL = _env.get("PLATFORM_API_URL", "https://api.mijnthuisdata.nl")

CONF_AGENT_TOKEN = "agent_token"
CONF_DEVICE_ID = "device_id"
CONF_HOST_OVERRIDES = "host_overrides"  # {customer_integration_id: host} — alleen device_poll

AGENT_TOKEN_PREFIX = "mtd_agent_"

# Interne timing-constanten — zelfde waarden als mtd-agent/config.py, zodat
# beide agent-varianten zich hetzelfde gedragen richting het platform.
READINGS_FLUSH_INTERVAL_S = 30
HEALTH_FLUSH_INTERVAL_S = 60
WS_RECONNECT_DELAY_S = 10
CONFIG_REFRESH_INTERVAL_S = 900

DEFAULT_POLL_INTERVAL_S = 10

# Sub-integraties die deze agent-variant ondersteunt (v1: HomeWizard, v2: Enphase
# via HA's officiële enphase_envoy-integratie — alleen ha_entity source_mode,
# geen eigen device_poll-collector nodig, zie coordinator.py/discovery.py).
SUPPORTED_INTEGRATION_IDS = {"homewizard_p1", "homewizard_water", "enphase"}

# Bron-modus per sub-integratie, bepaald door het platform (zie discovery.py).
SOURCE_MODE_DEVICE_POLL = "device_poll"
SOURCE_MODE_HA_ENTITY = "ha_entity"

# HA-platform-domeinen die als bron kunnen dienen voor auto-discovery per
# integration_id. Meerdere kandidaten per integratie: HA's officiële
# HomeWizard Energy-integratie heet tegenwoordig "homewizard", maar
# oudere/custom varianten (van vóór opname in HA core) gebruikten soms
# "homewizard_energy" — beide accepteren voorkomt een stille mismatch.
DISCOVERY_HA_PLATFORMS = {
    "homewizard_p1": ("homewizard", "homewizard_energy"),
    "homewizard_water": ("homewizard", "homewizard_energy"),
    # HA's officiële Enphase Envoy-integratie ("enphase_envoy") levert de
    # omvormer-/gateway-entiteiten al kant-en-klaar — geen eigen collector
    # nodig, alleen ha_entity source_mode (zie discovery.py).
    "enphase": ("enphase_envoy",),
}
