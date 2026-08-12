"""MijnThuisData Agent — setup. Bouwt de WS-client en coordinators op bij
setup, ruimt ze netjes op bij unload."""
from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers import device_registry as dr, entity_registry as er, issue_registry as ir

from .const import (
    CONF_AGENT_TOKEN,
    CONF_HOST_OVERRIDES,
    DOMAIN,
    SOURCE_MODE_DEVICE_POLL,
    SOURCE_MODE_HA_ENTITY,
    SUPPORTED_INTEGRATION_IDS,
)
from .discovery import HaSourceDiscovery
from .coordinator import MijnThuisDataAgentPollCoordinator
from .price_forecast import PriceCoordinator
from .pv_forecast import PvForecastCoordinator
from .queue import ReadingQueue
from .ws_client import MijnThuisDataAgentWsClient

log = logging.getLogger(__name__)

PLATFORMS = ["sensor", "binary_sensor", "button", "switch"]


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    hass.data.setdefault(DOMAIN, {})

    db_path = hass.config.path("mijnthuisdata_agent", "readings.db")
    queue = await hass.async_add_executor_job(ReadingQueue, db_path)

    pv_forecast_coordinator = PvForecastCoordinator(hass, entry.data[CONF_AGENT_TOKEN])
    price_coordinator = PriceCoordinator(hass, entry.data[CONF_AGENT_TOKEN])
    entry_data = {
        "coordinators": {}, "queue": queue, "setup_done": False,
        "pv_forecast_coordinator": pv_forecast_coordinator,
        "price_coordinator": price_coordinator,
    }
    hass.data[DOMAIN][entry.entry_id] = entry_data

    def _health_snapshot() -> list[dict]:
        return [c.health_status() for c in entry_data["coordinators"].values()]

    async def _apply_config(payload: dict) -> None:
        await _apply_config_impl(hass, entry, entry_data, payload)

    ws_client = MijnThuisDataAgentWsClient(
        hass, entry.data[CONF_AGENT_TOKEN], queue, _apply_config, _health_snapshot,
        coordinators=entry_data["coordinators"],
    )
    entry_data["ws_client"] = ws_client

    discovery = HaSourceDiscovery(hass, ws_client.send_discovery)
    entry_data["discovery"] = discovery
    # report_all() pas versturen zodra de WS-verbinding daadwerkelijk
    # geauthenticeerd is (zie ws_client.py) — meteen na .start() aanroepen
    # verliest het bericht stilletjes omdat de socket er dan nog niet is.
    ws_client.set_on_connected(discovery.report_all)

    # Initiële config ophalen vóór het forwarden naar sensor-platform, zodat
    # de eerste entiteiten meteen aanwezig zijn i.p.v. pas na de eerste
    # WS-push (zelfde volgorde-overweging als de bestaande mijnthuisdata-
    # component: ConfigEntryNotReady moet vóór forward_entry_setups gebeuren).
    config_fetch_ok = await ws_client.refetch_config()

    # Eenmalige opruimronde bij opstarten: verwijdert apparaten/entiteiten
    # van dit domein die niet meer bij een huidige, geldige sub-integratie
    # horen — dekt niet alleen toekomstige verwijderingen (zie de "removed"-
    # tak in _apply_config_impl) maar ook al bestaande weesapparaten van
    # vóór die logica bestond (bv. van eerder testen met meerdere,
    # overlappende koppelingen). Alleen uitvoeren als de config-fetch echt
    # gelukt is — anders is entry_data["coordinators"] leeg door een
    # tijdelijke netwerkfout, en zou dit alles ten onrechte als verweesd
    # bestempelen en definitief verwijderen.
    # entry.entry_id is zelf ook een geldige apparaat-identifier (het
    # agent-brede device van binary_sensor.py/sensor.py/button.py, zie
    # agent_device_info()) — geen customer_integration_id, dus moet expliciet
    # aan de geldige set toegevoegd worden, anders ziet reconcile 'm bij elke
    # herlaad ten onrechte als verweesd en verwijdert 'm.
    if config_fetch_ok:
        valid_cids = set(entry_data["coordinators"].keys()) | {entry.entry_id}
        _reconcile_ha_devices(hass, valid_cids)
    else:
        log.warning("initiële config-fetch mislukt — opruimronde overgeslagen om verweesde apparaten niet ten onrechte te verwijderen")

    ws_client.start()
    discovery.start()

    # Eerste ophaal-poging niet blokkerend/fataal maken (async_refresh i.p.v.
    # async_config_entry_first_refresh): een tijdelijk onbereikbaar forecast-
    # endpoint mag de rest van de agent-setup niet blokkeren — de coordinator
    # probeert het vanzelf opnieuw op PV_FORECAST_UPDATE_INTERVAL.
    await pv_forecast_coordinator.async_refresh()
    await price_coordinator.async_refresh()

    # Vangnet naast de report_all()-aanroep bij WS-connect en bij
    # entity_registry_updated-events: bij een HA-herstart verbindt deze
    # integratie soms sneller met het platform dan HA's eigen
    # bron-integratie (bv. HomeWizard) klaar is met het (opnieuw)
    # registreren van zijn entiteiten — de eerste discovery-rapportage komt
    # dan terecht leeg terug en wordt daarna nooit vanzelf herhaald, want er
    # is geen nieuw entity_registry_updated-event voor al bestaande
    # entiteiten. Probeer het daarom na een korte vertraging nog eens.
    #
    # Moet een @callback-gedecoreerde functie zijn, geen kale lambda — HA's
    # thread-veiligheidscontrole accepteert hass.async_create_task() alleen
    # vanuit een als zodanig herkende event-loop-callback, anders gooit
    # report_non_thread_safe_operation() een RuntimeError (zichtbaar als
    # "Future exception was never retrieved" in het logboek).
    from homeassistant.core import callback as ha_callback
    from homeassistant.helpers.event import async_call_later

    @ha_callback
    def _delayed_rediscover(_now) -> None:
        hass.async_create_task(discovery.report_all())

    entry.async_on_unload(async_call_later(hass, 30, _delayed_rediscover))

    # Periodieke Repairs-check: waarschuwt in Instellingen → Systeem →
    # Reparaties bij een ongeldig token of een langdurig verbroken
    # verbinding terwijl er readings blijven liggen — dingen die de klant
    # anders alleen op het platform zou zien, niet in HA zelf.
    from homeassistant.helpers.event import async_track_time_interval

    async def _repairs_check(_now) -> None:
        await _check_repairs(hass, entry, ws_client, queue)

    entry.async_on_unload(
        async_track_time_interval(hass, _repairs_check, timedelta(minutes=5))
    )

    await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)
    entry_data["setup_done"] = True
    entry.async_on_unload(entry.add_update_listener(_async_update_listener))

    return True


async def async_unload_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    entry_data = hass.data.get(DOMAIN, {}).get(entry.entry_id)
    if entry_data:
        await entry_data["ws_client"].stop()
        entry_data["discovery"].stop()

    unload_ok = await hass.config_entries.async_unload_platforms(entry, PLATFORMS)
    if unload_ok:
        hass.data[DOMAIN].pop(entry.entry_id, None)
        # Reparatie-meldingen horen niet te blijven hangen voor een
        # integratie die niet meer draait (bv. bij verwijderen).
        ir.async_delete_issue(hass, DOMAIN, f"{entry.entry_id}_invalid_token")
        ir.async_delete_issue(hass, DOMAIN, f"{entry.entry_id}_connection_lost")
    return unload_ok


async def _check_repairs(hass: HomeAssistant, entry: ConfigEntry,
                          ws_client: MijnThuisDataAgentWsClient, queue: ReadingQueue) -> None:
    """Toont/verwijdert actionable meldingen in Instellingen → Systeem →
    Reparaties. Twee gevallen, allebei pas na een marge (niet bij elke
    korte reconnect-blip, alleen als het een écht probleem lijkt):
    - ongeldig token (auth_error terwijl niet geauthenticeerd)
    - langdurig (>15 min) geen verbinding terwijl er readings blijven liggen
      die niet weg kunnen — de klant heeft dan wél data, maar die komt niet
      aan, zonder dat er in HA zelf iets op wijst."""
    token_issue_id = f"{entry.entry_id}_invalid_token"
    if not ws_client.authenticated and ws_client.auth_error:
        ir.async_create_issue(
            hass, DOMAIN, token_issue_id,
            is_fixable=False, severity=ir.IssueSeverity.ERROR,
            translation_key="invalid_token",
            translation_placeholders={"error": ws_client.auth_error},
        )
    else:
        ir.async_delete_issue(hass, DOMAIN, token_issue_id)

    connection_issue_id = f"{entry.entry_id}_connection_lost"
    disconnected_long_enough = (
        ws_client.disconnected_since is not None
        and datetime.now(timezone.utc) - ws_client.disconnected_since > timedelta(minutes=15)
    )
    if disconnected_long_enough and not ws_client.auth_error:
        backlog = await hass.async_add_executor_job(queue.count_unsynced)
        if backlog > 0:
            ir.async_create_issue(
                hass, DOMAIN, connection_issue_id,
                is_fixable=False, severity=ir.IssueSeverity.WARNING,
                translation_key="connection_lost",
                translation_placeholders={"backlog": str(backlog)},
            )
        else:
            ir.async_delete_issue(hass, DOMAIN, connection_issue_id)
    else:
        ir.async_delete_issue(hass, DOMAIN, connection_issue_id)


async def _async_update_listener(hass: HomeAssistant, entry: ConfigEntry) -> None:
    await hass.config_entries.async_reload(entry.entry_id)


async def _apply_config_impl(hass: HomeAssistant, entry: ConfigEntry, entry_data: dict, payload: dict) -> None:
    """Verwerkt een plugin_sync-configpush: voegt coordinators toe/verwijdert
    ze, en past source_mode/host/poll_interval aan. Per sub-integratie in
    ha_entity-modus wordt de HaSourceDiscovery-subscriptie (op)nieuw gezet
    zodra de entity_id van het platform binnenkomt."""
    integrations = payload.get("plugins", payload.get("integrations", []))
    queue: ReadingQueue = entry_data["queue"]
    discovery: HaSourceDiscovery = entry_data["discovery"]
    ws_client: MijnThuisDataAgentWsClient = entry_data["ws_client"]
    coordinators: dict[str, MijnThuisDataAgentPollCoordinator] = entry_data["coordinators"]
    device_id = ws_client.device_id or entry.unique_id or entry.entry_id
    host_overrides = entry.options.get(CONF_HOST_OVERRIDES, {})

    # delivery_interval_seconds is platform-instelbaar via de "Aanlevering aan
    # server"-kaart op de device-pagina (zelfde veld als bij de Pi-bridge).
    ws_client.set_flush_interval(payload.get("delivery_interval_seconds"))

    seen_ids = set()
    changed = False

    # PV-forecast-/prijssensoren aan/uit — instelbaar op de device-pagina in het
    # platform. Bij uitzetten expliciet opruimen (zie _remove_ha_entities_and_device
    # hieronder), anders blijven ze als "niet beschikbaar" staan; bij (weer) aanzetten
    # is alleen een reload nodig, sensor.py voegt ze dan vanzelf weer toe.
    prev_pv_enabled = entry_data.get("pv_forecast_enabled", True)
    prev_price_enabled = entry_data.get("price_sensors_enabled", True)
    pv_forecast_enabled = payload.get("pv_forecast_sensors_enabled", True)
    price_sensors_enabled = payload.get("price_sensors_enabled", True)

    if prev_pv_enabled and not pv_forecast_enabled:
        _remove_ha_entities_and_device(hass, f"{entry.entry_id}_pv")
    if prev_price_enabled and not price_sensors_enabled:
        _remove_ha_entities_and_device(hass, f"{entry.entry_id}_price_electricity")
        _remove_ha_entities_and_device(hass, f"{entry.entry_id}_price_gas")
    if pv_forecast_enabled != prev_pv_enabled or price_sensors_enabled != prev_price_enabled:
        changed = True

    entry_data["pv_forecast_enabled"] = pv_forecast_enabled
    entry_data["price_sensors_enabled"] = price_sensors_enabled
    for integ in integrations:
        integration_id = integ.get("integration_id") or integ.get("type")
        if integration_id not in SUPPORTED_INTEGRATION_IDS or not integ.get("enabled", True):
            continue
        cid = integ["id"]
        seen_ids.add(cid)
        config = integ.get("config") or {}
        source_mode = config.get("source_mode", SOURCE_MODE_DEVICE_POLL)
        host = config.get("host") or host_overrides.get(cid)
        # entity_ids (lijst): automatisch alle door discovery herkende
        # entiteiten van het gematchte HA-apparaat (zie discovery.py) — geen
        # losse entity-selectie meer. entity_id (enkelvoud) blijft ondersteund
        # als fallback voor nog niet-gemigreerde config van vóór deze wijziging.
        entity_ids = config.get("entity_ids") or ([config["entity_id"]] if config.get("entity_id") else [])
        poll_interval = integ.get("poll_interval") or 10
        integration_name = integ.get("integration_name")
        instance_label = integ.get("name")

        existing = coordinators.get(cid)
        if existing is None:
            coord = MijnThuisDataAgentPollCoordinator(
                hass, device_id, cid, integration_id, source_mode, host, poll_interval,
                queue, on_reading_stored=None,
                integration_name=integration_name, instance_label=instance_label,
                config=config,
            )
            coordinators[cid] = coord
            changed = True
        else:
            coord = existing
            coord.source_mode = source_mode
            coord.host = host
            coord.config = config
            coord.integration_name = integration_name or integration_id
            coord.instance_label = instance_label
            # update_interval wordt maar één keer bij constructie gezet —
            # zonder dit hier ook bij te werken blijft een bestaande
            # coordinator op zijn oorspronkelijke schema doorpollen, ook nadat
            # source_mode inmiddels naar ha_entity is omgezet (zie eerdere
            # bug: readings met de oude homewizard_p1-veldnamen bleven
            # binnenkomen na het wisselen naar de HA-plugin).
            coord.update_interval = (
                timedelta(seconds=poll_interval) if source_mode == SOURCE_MODE_DEVICE_POLL else None
            )

        if source_mode == SOURCE_MODE_HA_ENTITY and entity_ids:
            # Zeg abonnementen op entiteiten op die niet meer in de nieuwe
            # lijst staan (bv. na een discovery-fix die eerder ten onrechte
            # meegenomen entiteiten, zoals battery_group, alsnog uitsluit) —
            # anders blijft de agent die op de achtergrond gewoon volgen.
            stale_ids = coord.subscribed_entity_ids - set(entity_ids)
            if stale_ids:
                discovery.unsubscribe_entities(cid, list(stale_ids))
            discovery.subscribe_entities(
                cid, device_id, integration_id, entity_ids, _make_ingest(coord), _make_batch_ingest(coord),
            )
            coord.subscribed_entity_ids = set(entity_ids)
        elif source_mode == SOURCE_MODE_DEVICE_POLL:
            discovery.unsubscribe_entities(cid, list(coord.subscribed_entity_ids) or entity_ids)
            coord.subscribed_entity_ids = set()
            if existing is None:
                try:
                    await coord.async_config_entry_first_refresh()
                except Exception as e:
                    # Eén sub-integratie die bij de eerste poll faalt (bv. een
                    # verkeerd wachtwoord, of tijdelijk onbereikbare Envoy) mag
                    # niet de hele agent-opzet blokkeren — anders belandt de
                    # complete "MijnThuisData Agent"-integratie in een
                    # herhaal-lus, ook voor andere, wél werkende koppelingen.
                    # De fout blijft zichtbaar via coord.last_error (zie
                    # health_status(), doorgestuurd naar de platform-UI).
                    log.warning("eerste poll van sub-integratie %s (%s) mislukt: %s",
                                cid, integration_id, e)
                    coord.last_error = str(e)

    removed = set(coordinators) - seen_ids
    for cid in removed:
        coord = coordinators.pop(cid, None)
        if coord and coord.subscribed_entity_ids:
            discovery.unsubscribe_entities(cid, list(coord.subscribed_entity_ids))
        # Een reload alleen laat de HA-entiteiten/het HA-apparaat van deze
        # sub-integratie gewoon staan (als "niet beschikbaar", zie eerdere
        # ervaring) — ze horen bij een verwijderde koppeling op het platform,
        # dus expliciet opruimen i.p.v. laten verweesen.
        _remove_ha_entities_and_device(hass, cid)
        changed = True

    if changed and entry_data.get("setup_done"):
        # Nieuwe/verwijderde sub-integraties zijn nieuwe/verdwenen sensor-
        # entiteiten — herlaad het sensor-platform zodat die meegenomen worden.
        # Tijdens de allereerste config-fetch in async_setup_entry (vóór
        # forward_entry_setups) is dit nog niet aan de orde: de initiële set
        # coordinators wordt daar via de normale platform-setup opgepikt.
        #
        # BELANGRIJK: niet awaiten in dezelfde call-stack als hier — deze
        # functie draait via ws_client._handle_message() binnen de
        # _connection_loop-task van ws_client zelf. async_reload ->
        # async_unload_entry -> ws_client.stop() annuleert onder andere die
        # exacte task (self-cancellation), wat de WS-verbinding/flush-loop
        # blijvend kan laten vastlopen. Plan de reload daarom als losse task
        # zodat de huidige message-handling eerst normaal kan afronden.
        hass.async_create_task(hass.config_entries.async_reload(entry.entry_id))


def _make_ingest(coordinator: MijnThuisDataAgentPollCoordinator):
    def _ingest(reading) -> None:
        coordinator.hass.async_create_task(coordinator.ingest_readings([reading]))
    return _ingest


def _reconcile_ha_devices(hass: HomeAssistant, valid_cids: set[str]) -> None:
    """Verwijdert bij opstarten alle HA-apparaten van dit domein waarvan de
    customer_integration_id (het tweede element van de identifier-tuple,
    zie sensor.py's DeviceInfo) niet meer voorkomt in de zojuist opgehaalde,
    geldige config — vangt zowel toekomstige verwijderingen op als
    historische weesapparaten die al bestonden vóórdat deze opruimlogica
    er was (bv. van eerder testen met dubbele/overlappende koppelingen)."""
    device_reg = dr.async_get(hass)
    for device in list(device_reg.devices.values()):
        for domain, cid in device.identifiers:
            if domain == DOMAIN and cid not in valid_cids:
                log.info("opruiming: verwijder verweesd HA-apparaat voor customer_integration_id=%s", cid)
                _remove_ha_entities_and_device(hass, cid)
                break


def _remove_ha_entities_and_device(hass: HomeAssistant, cid: str) -> None:
    """Verwijdert alle lokale HA-sensor-entiteiten en het HA-apparaat van een
    sub-integratie die niet meer in de platform-config voorkomt (verwijderd
    of losgekoppeld). Zonder dit blijven ze permanent als "niet beschikbaar"
    in HA staan — de sensor-entiteiten zelf worden namelijk nooit
    automatisch opgeruimd door alleen te stoppen met updaten, zie
    sensor.py::MijnThuisDataAgentSensor's unique_id-opbouw ({cid}_{metric})."""
    entity_reg = er.async_get(hass)
    prefix = f"{cid}_"
    for entry in list(entity_reg.entities.values()):
        if entry.platform == DOMAIN and entry.unique_id.startswith(prefix):
            entity_reg.async_remove(entry.entity_id)

    device_reg = dr.async_get(hass)
    device = device_reg.async_get_device(identifiers={(DOMAIN, cid)})
    if device:
        device_reg.async_remove_device(device.id)


def _make_batch_ingest(coordinator: MijnThuisDataAgentPollCoordinator):
    """Zelfde als _make_ingest, maar voor een hele lijst readings in één
    aanroep — gebruikt voor de initiële-waarden-batch bij het abonneren (zie
    discovery.py::subscribe_entities) zodat niet per entiteit een aparte,
    gelijktijdig lopende achtergrondtaak ontstaat die elkaar kan overlappen
    bij het aanmaken van sensor-entiteiten."""
    def _ingest(readings: list) -> None:
        coordinator.hass.async_create_task(coordinator.ingest_readings(readings))
    return _ingest
