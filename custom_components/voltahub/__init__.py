"""Voltahub Agent — setup. Builds the WS client and coordinators on setup,
cleans them up neatly on unload."""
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
from .coordinator import VoltahubAgentPollCoordinator
from .price_forecast import PriceCoordinator
from .pv_forecast import PvForecastCoordinator
from .queue import ReadingQueue
from .ws_client import VoltahubAgentWsClient

log = logging.getLogger(__name__)

PLATFORMS = ["sensor", "binary_sensor", "button", "switch"]


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    hass.data.setdefault(DOMAIN, {})

    db_path = hass.config.path("voltahub", "readings.db")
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

    ws_client = VoltahubAgentWsClient(
        hass, entry.data[CONF_AGENT_TOKEN], queue, _apply_config, _health_snapshot,
        coordinators=entry_data["coordinators"],
    )
    entry_data["ws_client"] = ws_client

    discovery = HaSourceDiscovery(hass, ws_client.send_discovery)
    entry_data["discovery"] = discovery
    # Only send report_all() once the WS connection is actually
    # authenticated (see ws_client.py) — calling it right after .start()
    # would silently lose the message because the socket doesn't exist yet.
    ws_client.set_on_connected(discovery.report_all)

    # Fetch the initial config before forwarding to the sensor platform, so
    # the first entities are present immediately instead of only after the
    # first WS push (same ordering consideration as the existing
    # voltahub component: ConfigEntryNotReady must happen before
    # forward_entry_setups).
    config_fetch_ok = await ws_client.refetch_config()

    # One-time cleanup pass on startup: removes devices/entities of this
    # domain that no longer belong to a current, valid sub-integration —
    # this covers not only future removals (see the "removed" branch in
    # _apply_config_impl) but also orphaned devices that already existed
    # before that logic existed (e.g. from earlier testing with multiple,
    # overlapping links). Only run this if the config fetch actually
    # succeeded — otherwise entry_data["coordinators"] is empty due to a
    # temporary network error, and this would wrongly mark everything as
    # orphaned and delete it permanently.
    # entry.entry_id is itself also a valid device identifier (the
    # agent-wide device from binary_sensor.py/sensor.py/button.py, see
    # agent_device_info()) — not a customer_integration_id, so it must be
    # explicitly added to the valid set, otherwise reconcile would wrongly
    # see it as orphaned on every reload and remove it.
    if config_fetch_ok:
        valid_cids = set(entry_data["coordinators"].keys()) | {entry.entry_id}
        _reconcile_ha_devices(hass, valid_cids)
    else:
        log.warning("initial config fetch failed — skipping cleanup pass to avoid wrongly removing orphaned devices")

    ws_client.start()
    discovery.start()

    # Make the first fetch attempt non-blocking/non-fatal (async_refresh
    # instead of async_config_entry_first_refresh): a temporarily
    # unreachable forecast endpoint must not block the rest of the agent
    # setup — the coordinator retries automatically on
    # PV_FORECAST_UPDATE_INTERVAL.
    await pv_forecast_coordinator.async_refresh()
    await price_coordinator.async_refresh()

    # Safety net alongside the report_all() call on WS connect and on
    # entity_registry_updated events: on an HA restart this integration
    # sometimes connects to the platform faster than HA's own source
    # integration (e.g. HomeWizard) has finished (re-)registering its
    # entities — the first discovery report then comes back empty and is
    # never repeated automatically afterwards, since there is no new
    # entity_registry_updated event for already-existing entities. So try
    # again after a short delay.
    #
    # Must be a @callback-decorated function, not a bare lambda — HA's
    # thread-safety check only accepts hass.async_create_task() from
    # something recognized as such an event-loop callback, otherwise
    # report_non_thread_safe_operation() raises a RuntimeError (visible as
    # "Future exception was never retrieved" in the log).
    from homeassistant.core import callback as ha_callback
    from homeassistant.helpers.event import async_call_later

    @ha_callback
    def _delayed_rediscover(_now) -> None:
        hass.async_create_task(discovery.report_all())

    entry.async_on_unload(async_call_later(hass, 30, _delayed_rediscover))

    # Periodic Repairs check: warns in Settings → System → Repairs on an
    # invalid token or a prolonged lost connection while readings keep
    # piling up — things the customer would otherwise only see on the
    # platform, not in HA itself.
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
        # Repair notices shouldn't keep hanging around for an integration
        # that's no longer running (e.g. when removed).
        ir.async_delete_issue(hass, DOMAIN, f"{entry.entry_id}_invalid_token")
        ir.async_delete_issue(hass, DOMAIN, f"{entry.entry_id}_connection_lost")
    return unload_ok


async def _check_repairs(hass: HomeAssistant, entry: ConfigEntry,
                          ws_client: VoltahubAgentWsClient, queue: ReadingQueue) -> None:
    """Shows/removes actionable notices in Settings → System → Repairs. Two
    cases, both only after a margin (not on every short reconnect blip,
    only when it looks like a real problem):
    - invalid token (auth_error while not authenticated)
    - prolonged (>15 min) no connection while readings keep piling up that
      can't be delivered — the customer does have data in that case, but it
      isn't arriving, without HA itself pointing this out."""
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
    """Processes a plugin_sync config push: adds/removes coordinators, and
    adjusts source_mode/host/poll_interval. For each sub-integration in
    ha_entity mode, the HaSourceDiscovery subscription is (re-)set as soon
    as the entity_id arrives from the platform."""
    integrations = payload.get("plugins", payload.get("integrations", []))
    queue: ReadingQueue = entry_data["queue"]
    discovery: HaSourceDiscovery = entry_data["discovery"]
    ws_client: VoltahubAgentWsClient = entry_data["ws_client"]
    coordinators: dict[str, VoltahubAgentPollCoordinator] = entry_data["coordinators"]
    device_id = ws_client.device_id or entry.unique_id or entry.entry_id
    host_overrides = entry.options.get(CONF_HOST_OVERRIDES, {})

    # delivery_interval_seconds is platform-configurable via the "Delivery to
    # server" card on the device page (same field as for the Pi bridge).
    ws_client.set_flush_interval(payload.get("delivery_interval_seconds"))

    seen_ids = set()
    changed = False

    # PV forecast/price sensors on/off — configurable on the device page in
    # the platform. When turned off, clean up explicitly (see
    # _remove_ha_entities_and_device below), otherwise they'd remain stuck as
    # "unavailable"; when turned on again, only a reload is needed, sensor.py
    # then adds them again automatically.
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
        # entity_ids (list): automatically all entities recognized by
        # discovery for the matched HA device (see discovery.py) — no more
        # separate entity selection. entity_id (singular) remains supported
        # as a fallback for not-yet-migrated config from before this change.
        entity_ids = config.get("entity_ids") or ([config["entity_id"]] if config.get("entity_id") else [])
        poll_interval = integ.get("poll_interval") or 10
        integration_name = integ.get("integration_name")
        instance_label = integ.get("name")

        existing = coordinators.get(cid)
        if existing is None:
            coord = VoltahubAgentPollCoordinator(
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
            # update_interval is only set once at construction — without
            # also updating it here, an existing coordinator would keep
            # polling on its original schedule, even after source_mode has
            # since been changed to ha_entity (see earlier bug: readings
            # with the old homewizard_p1 field names kept coming in after
            # switching to the HA plugin).
            coord.update_interval = (
                timedelta(seconds=poll_interval) if source_mode == SOURCE_MODE_DEVICE_POLL else None
            )

        if source_mode == SOURCE_MODE_HA_ENTITY and entity_ids:
            # Cancel subscriptions to entities that are no longer in the new
            # list (e.g. after a discovery fix that now excludes entities
            # that were previously wrongly included, such as
            # battery_group) — otherwise the agent keeps tracking them in
            # the background.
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
                    # One sub-integration failing on its first poll (e.g. a
                    # wrong password, or a temporarily unreachable Envoy)
                    # must not block the entire agent setup — otherwise the
                    # whole "Voltahub Agent" integration ends up in a retry
                    # loop, even for other, working links. The error remains
                    # visible via coord.last_error (see health_status(),
                    # forwarded to the platform UI).
                    log.warning("first poll of sub-integration %s (%s) failed: %s",
                                cid, integration_id, e)
                    coord.last_error = str(e)

    removed = set(coordinators) - seen_ids
    for cid in removed:
        coord = coordinators.pop(cid, None)
        if coord and coord.subscribed_entity_ids:
            discovery.unsubscribe_entities(cid, list(coord.subscribed_entity_ids))
        # A reload alone would leave the HA entities/HA device of this
        # sub-integration in place (as "unavailable", based on earlier
        # experience) — they belong to a link that was removed on the
        # platform, so clean up explicitly instead of leaving them orphaned.
        _remove_ha_entities_and_device(hass, cid)
        changed = True

    if changed and entry_data.get("setup_done"):
        # New/removed sub-integrations mean new/disappeared sensor
        # entities — reload the sensor platform so those get picked up.
        # During the very first config fetch in async_setup_entry (before
        # forward_entry_setups) this doesn't apply yet: the initial set of
        # coordinators is picked up there via the normal platform setup.
        #
        # IMPORTANT: do not await in the same call stack as here — this
        # function runs via ws_client._handle_message() inside ws_client's
        # own _connection_loop task. async_reload -> async_unload_entry ->
        # ws_client.stop() cancels that exact task among others
        # (self-cancellation), which can leave the WS connection/flush loop
        # permanently stuck. So schedule the reload as a separate task, so
        # the current message handling can finish normally first.
        hass.async_create_task(hass.config_entries.async_reload(entry.entry_id))


def _make_ingest(coordinator: VoltahubAgentPollCoordinator):
    def _ingest(reading) -> None:
        coordinator.hass.async_create_task(coordinator.ingest_readings([reading]))
    return _ingest


def _reconcile_ha_devices(hass: HomeAssistant, valid_cids: set[str]) -> None:
    """On startup, removes all HA devices of this domain whose
    customer_integration_id (the second element of the identifier tuple,
    see sensor.py's DeviceInfo) no longer appears in the just-fetched,
    valid config — this catches both future removals and historical
    orphaned devices that already existed before this cleanup logic was
    added (e.g. from earlier testing with duplicate/overlapping links)."""
    device_reg = dr.async_get(hass)
    for device in list(device_reg.devices.values()):
        for domain, cid in device.identifiers:
            if domain == DOMAIN and cid not in valid_cids:
                log.info("cleanup: removing orphaned HA device for customer_integration_id=%s", cid)
                _remove_ha_entities_and_device(hass, cid)
                break


def _remove_ha_entities_and_device(hass: HomeAssistant, cid: str) -> None:
    """Removes all local HA sensor entities and the HA device of a
    sub-integration that no longer appears in the platform config (removed
    or unlinked). Without this, they'd remain permanently stuck as
    "unavailable" in HA — the sensor entities themselves are never
    automatically cleaned up by simply stopping updates, see
    sensor.py::VoltahubAgentSensor's unique_id construction
    ({cid}_{metric})."""
    entity_reg = er.async_get(hass)
    prefix = f"{cid}_"
    for entry in list(entity_reg.entities.values()):
        if entry.platform == DOMAIN and entry.unique_id.startswith(prefix):
            entity_reg.async_remove(entry.entity_id)

    device_reg = dr.async_get(hass)
    device = device_reg.async_get_device(identifiers={(DOMAIN, cid)})
    if device:
        device_reg.async_remove_device(device.id)


def _make_batch_ingest(coordinator: VoltahubAgentPollCoordinator):
    """Same as _make_ingest, but for a whole list of readings in one call —
    used for the initial-values batch when subscribing (see
    discovery.py::subscribe_entities) so that a separate, concurrently
    running background task isn't created per entity, which could overlap
    with each other when creating sensor entities."""
    def _ingest(readings: list) -> None:
        coordinator.hass.async_create_task(coordinator.ingest_readings(readings))
    return _ingest
