"""One coordinator per configured HomeWizard sub-integration. source_mode
("device_poll" | "ha_entity") is determined by the platform (see
discovery.py) and arrives via the plugin_sync config push — not chosen
locally. Both modes end up at the same handler: (a) update coordinator data
for the sensor entities, (b) write to queue.py's ReadingQueue, (c) remember
the latest status for the next health send."""
from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

from homeassistant.core import HomeAssistant
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed

from .const import DEFAULT_POLL_INTERVAL_S, SOURCE_MODE_DEVICE_POLL, SOURCE_MODE_HA_ENTITY
from .enphase import collect_enphase
from .history_sync import async_backfill_history
from .homewizard_p1 import collect_p1
from .homewizard_water import collect_water
from .plugin_base import Reading
from .queue import ReadingQueue

log = logging.getLogger(__name__)

_COLLECTORS = {
    "homewizard_p1": collect_p1,
    "homewizard_water": collect_water,
    "enphase": collect_enphase,
}


class VoltahubAgentPollCoordinator(DataUpdateCoordinator):
    """One instance per customer_integration_id. In device_poll mode it polls
    itself on its poll_interval; in ha_entity mode it doesn't produce its own
    updates — the HaSourceDiscovery subscription pushes readings in via
    ingest_reading() as soon as the linked HA entity changes value."""

    def __init__(self, hass: HomeAssistant, device_id: str, customer_integration_id: str,
                 integration_id: str, source_mode: str, host: str | None,
                 poll_interval_s: int, queue: ReadingQueue, on_reading_stored,
                 integration_name: str | None = None, instance_label: str | None = None,
                 config: dict | None = None) -> None:
        self.device_id = device_id
        self.customer_integration_id = customer_integration_id
        self.integration_id = integration_id
        self.source_mode = source_mode
        self.host = host
        # Full sub-integration config (e.g. Enphase's username/password/serial,
        # in addition to host) — needed for collectors that need more than
        # just a host. _collector_cache is a per-coordinator scratch dict that
        # such a collector can use to hold on to something between polls (e.g.
        # the Enlighten JWT token, see enphase.py::collect_enphase) — the HA
        # agent has no database of its own, so this only survives the
        # coordinator itself, not an HA restart.
        self.config = config or {}
        self._collector_cache: dict = {}
        # Display name for the HA device card (sensor.py) — the platform's
        # human-readable catalog name (e.g. "HomeWizard P1 Meter") instead of
        # the technical integration_id, plus the instance label in
        # parentheses so multiple links of the same type can be told apart
        # (see app/routers/agent.py::_build_config_payload for the
        # integration_name/name fields that populate this).
        self.integration_name = integration_name or integration_id
        self.instance_label = instance_label
        self._queue = queue
        self._session = async_get_clientsession(hass)
        self._on_reading_stored = on_reading_stored
        self.last_reading_at: datetime | None = None
        self.last_error: str | None = None
        # Tracked by __init__.py::_apply_config_impl so that when the
        # entity_ids list changes (e.g. after a discovery fix) the old,
        # no-longer-wanted subscriptions (see discovery.py::subscribe_entities)
        # are actually unsubscribed instead of lingering in the background.
        self.subscribed_entity_ids: set[str] = set()
        # Status of the "Sync history" button (button.py) — only relevant
        # for ha_entity, see async_start_backfill().
        self.backfill_status: str | None = None
        self._backfill_running = False

        update_interval = (
            timedelta(seconds=poll_interval_s or DEFAULT_POLL_INTERVAL_S)
            if source_mode == SOURCE_MODE_DEVICE_POLL else None
        )
        super().__init__(
            hass, log, name=f"voltahub_{integration_id}_{customer_integration_id}",
            update_interval=update_interval,
        )

    async def _async_update_data(self) -> dict[str, float]:
        if self.source_mode != SOURCE_MODE_DEVICE_POLL:
            return self.data or {}
        collector = _COLLECTORS.get(self.integration_id)
        if not collector or not self.host:
            raise UpdateFailed(f"No collector/host for {self.integration_id}")
        try:
            readings = await collector(self._session, self.device_id, self.host,
                                        self.config, self._collector_cache)
        except Exception as e:
            self.last_error = str(e)
            raise UpdateFailed(str(e)) from e

        await self.ingest_readings(readings)
        return {r.metric: r.value for r in readings}

    async def ingest_readings(self, readings: list[Reading]) -> None:
        """Shared path for both source modes: writes to the durable queue and
        updates the coordinator data for the sensor entities."""
        for r in readings:
            await self.hass.async_add_executor_job(
                self._queue.store_reading, r.device_id, r.metric, r.value, r.unit,
                r.direction, r.source, r.timestamp.isoformat(), r.device_class, r.friendly_name,
            )
        self.last_reading_at = datetime.now(timezone.utc)
        self.last_error = None
        if readings:
            # Merge instead of replace — in ha_entity mode, usually only one
            # reading arrives per call (one state_changed event at a time).
            # async_set_updated_data(...) would then overwrite the entire
            # dataset with just that one metric, causing all other sensor
            # entities of this device to temporarily show "Unknown" until
            # their entity happens to change too.
            merged = {**(self.data or {}), **{r.metric: r.value for r in readings}}
            self.async_set_updated_data(merged)
        if self._on_reading_stored:
            self._on_reading_stored()

    async def async_start_backfill(self, queue: ReadingQueue) -> None:
        """Starts the one-off history backfill (history_sync.py) in the
        background — async_press() of the button (button.py) must not wait
        for this to finish itself. Only meaningful for ha_entity (see the
        module docstring of history_sync.py); button.py also only creates the
        button for those links, but the guard here also prevents accidental
        misuse if that ever changes. Only fetches long-term statistics (no
        day setting needed anymore) — usually takes at most a few seconds, so
        no separate progress reporting."""
        if self.source_mode != SOURCE_MODE_HA_ENTITY:
            log.warning("backfill refused for %s: only supported for ha_entity", self.customer_integration_id)
            return
        if self._backfill_running:
            log.info("backfill for %s already running, new request ignored", self.customer_integration_id)
            return

        self._backfill_running = True
        self.backfill_status = "in progress: fetching long-term history"
        self.async_update_listeners()

        try:
            entity_ids = sorted(self.subscribed_entity_ids)
            count = await async_backfill_history(
                self.hass, queue, self.device_id, self.integration_id, entity_ids,
            )
            self.backfill_status = f"completed: {count} readings ({datetime.now(timezone.utc).isoformat()})"
        except Exception as e:
            log.error("backfill for %s failed: %s", self.customer_integration_id, e)
            self.backfill_status = f"failed: {e}"
            # Also to last_error, since that's what the "Last error" sensor
            # (sensor.py) and health_status() read — backfill_status alone
            # caused a failed backfill (e.g. "database is locked") to stay
            # invisible in the app while sync had been broken for hours.
            self.last_error = f"backfill: {e}"
        finally:
            self._backfill_running = False
            self.async_update_listeners()

    def health_status(self) -> dict:
        return {
            "id": self.customer_integration_id,
            "status": "ok" if self.last_error is None else "error",
            "last_reading_at": self.last_reading_at.isoformat() if self.last_reading_at else None,
            "last_error": self.last_error,
        }
