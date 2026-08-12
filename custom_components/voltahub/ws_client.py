"""Persistent WS connection to the platform — a port of
mtd-agent/core/sync.py::SyncClient, adapted for HA's async event loop and
the queue.py-based durable buffer (instead of mtd-agent's own sqlite module).

Store-then-flush-then-mark: each collect() cycle first writes to
queue.py (synced=0), a periodic flush reads the not-yet-sent rows,
sends them, and only marks them as synced after a confirmed send — a
dropped connection simply leaves rows unsynced for the next
flush/reconnect."""
from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import datetime, timezone
from typing import Awaitable, Callable

import aiohttp
from homeassistant.core import HomeAssistant
from homeassistant.helpers.aiohttp_client import async_get_clientsession

from .const import (
    AGENT_TOKEN_PREFIX,
    CONFIG_REFRESH_INTERVAL_S,
    HEALTH_FLUSH_INTERVAL_S,
    PLATFORM_API_URL,
    PLATFORM_WS_URL,
    READINGS_FLUSH_INTERVAL_S,
    WS_RECONNECT_DELAY_S,
)
from .queue import ReadingQueue

log = logging.getLogger(__name__)

AGENT_VERSION = "0.1.0"

# Must match queue.py::unsynced_readings()'s default limit — passed explicitly
# instead of relying on that default, so that the "is this the last,
# smaller batch" check in _flush_readings() below always holds, even if
# that default ever changes.
_FLUSH_BATCH_LIMIT = 500


class VoltahubAgentWsClient:
    def __init__(self, hass: HomeAssistant, token: str, queue: ReadingQueue,
                 on_config: Callable[[dict], Awaitable[None]],
                 health_snapshot: Callable[[], list[dict]],
                 on_connected: Callable[[], Awaitable[None]] | None = None,
                 coordinators: dict | None = None) -> None:
        self._hass = hass
        self._token = token
        self._queue = queue
        self._on_config = on_config
        self._health_snapshot = health_snapshot
        # Reference to entry_data["coordinators"] (the same dict object that
        # __init__.py mutates on every config push) — used to remotely
        # start a history sync per customer_integration_id, see
        # _handle_message()'s "start_history_sync". Not a copy: must always
        # see the current set of coordinators, even if it changes after this
        # client is constructed.
        self._coordinators = coordinators if coordinators is not None else {}
        # Called as soon as the WS connection is actually authenticated —
        # used to only send discovery.report_all() once there's really an
        # open socket (before this point, every _send() is silently dropped, see
        # _send()'s `if not self._ws: return False`).
        self._on_connected = on_connected
        self._session = async_get_clientsession(hass)
        self._ws: aiohttp.ClientWebSocketResponse | None = None
        self._started_at = time.monotonic()
        self.authenticated = False
        self.auth_error: str | None = None
        self.device_id: str | None = None
        # For the Repairs warning (see __init__.py::_check_repairs) —
        # since when the connection has been down, so that a brief reconnect blip
        # (WS_RECONNECT_DELAY_S=10s) doesn't trigger an unnecessary notification, only a
        # prolonged problem does.
        self.disconnected_since: datetime | None = None
        self._tasks: list[asyncio.Task] = []
        # Overridden by delivery_interval_seconds from the config push (platform-
        # configurable via the "Delivery to server" card on the device page) —
        # READINGS_FLUSH_INTERVAL_S remains the fallback as long as there's no config yet.
        self.flush_interval_s = READINGS_FLUSH_INTERVAL_S
        # For the status sensors (see sensor.py) — last successful
        # send of readings, regardless of whether there's currently anything to
        # send.
        self.last_sync_at: datetime | None = None

    def set_on_connected(self, callback: Callable[[], Awaitable[None]]) -> None:
        self._on_connected = callback

    def start(self) -> None:
        self._tasks = [
            self._hass.async_create_background_task(self._connection_loop(), "voltahub-ws-connection"),
            self._hass.async_create_background_task(self._readings_flush_loop(), "voltahub-readings-flush"),
            self._hass.async_create_background_task(self._health_flush_loop(), "voltahub-health-flush"),
            self._hass.async_create_background_task(self._config_refresh_loop(), "voltahub-config-refresh"),
        ]

    async def stop(self) -> None:
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
        self._tasks = []
        if self._ws is not None:
            await self._ws.close()

    async def send_discovery(self, integration_id: str, found_ha_integration: bool,
                              entities: list[str], customer_integration_id: str | None = None) -> bool:
        return await self._send({
            "channel": "discovery",
            "integration_id": integration_id,
            "customer_integration_id": customer_integration_id,
            "found_ha_integration": found_ha_integration,
            "entities": entities,
        })

    async def _connection_loop(self) -> None:
        while True:
            try:
                headers = {"X-Api-Key": self._token}
                async with self._session.ws_connect(
                    f"{PLATFORM_WS_URL}?token={self._token}", headers=headers
                ) as ws:
                    self._ws = ws
                    log.debug("WS handshake succeeded, waiting for authentication confirmation")
                    async for msg in ws:
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            await self._handle_message(json.loads(msg.data))
                        elif msg.type in (aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSED):
                            break
                    if not self.authenticated and not self.auth_error:
                        self.auth_error = "Connection dropped before authentication confirmation"
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("WS connection failed/dropped: %s — reconnecting in %ss", e, WS_RECONNECT_DELAY_S)
            self._ws = None
            self.authenticated = False
            if self.disconnected_since is None:
                self.disconnected_since = datetime.now(timezone.utc)
            await asyncio.sleep(WS_RECONNECT_DELAY_S)

    async def _handle_message(self, msg: dict) -> None:
        msg_type = msg.get("type")
        if msg_type == "connected":
            self.authenticated = True
            self.auth_error = None
            self.disconnected_since = None
            self.device_id = msg.get("device_id")
            log.info("connected and authenticated with platform (device_id=%s)", self.device_id)
            await self._send_health()
            # Try to drain the queue immediately as soon as there's a
            # connection, instead of waiting for the first regular
            # flush interval — otherwise a backlog built up during a
            # restart/outage would keep waiting unnecessarily for up to 30s
            # despite an already working connection.
            try:
                await self._flush_readings()
            except Exception as e:
                log.warning("flush right after connecting failed, will retry on the regular cycle: %s", e)
            if self._on_connected:
                await self._on_connected()
            return
        if msg_type == "error":
            self.auth_error = msg.get("detail") or "unknown error"
            self.authenticated = False
            log.error("authentication with platform failed: %s", self.auth_error)
            return

        channel = msg.get("channel")
        if channel == "config":
            plugins = msg.get("plugins", msg.get("integrations", []))
            log.info("config received: %d plugin(s)", len(plugins))
            await self._on_config(msg)
        elif channel == "command":
            command_id = msg.get("id") or msg.get("request_id")
            log.info("command received (not supported by this agent variant): id=%s", command_id)
            await self._send({"channel": "ack", "command_id": command_id, "status": "unsupported"})
        elif msg_type == "config_update":
            log.info("config_update signal received, refetching config")
            await self.refetch_config()
        elif msg_type == "flush_now":
            log.info("flush_now received, sending buffered readings right away")
            await self._flush_readings()
        elif msg_type == "start_history_sync":
            await self._handle_start_history_sync(msg)
        elif msg_type == "test_integration":
            # Required before the platform lets a homewizard_p1/water sub-integration
            # be saved (_require_recent_passing_test in
            # app/integrations/router.py) — the platform sends this via
            # ws_manager.request() and waits for a {"type":"test_result",...}
            # response with the same request_id (see mtd-agent/core/
            # sync.py::_handle_test_integration for the Pi equivalent).
            await self._handle_test_integration(msg)
        # msg_type == "update" (OTA of the agent core) doesn't apply to
        # an HA integration — updates go through HACS/HA itself, no action here.

    async def _handle_start_history_sync(self, msg: dict) -> None:
        """Remotely triggered one-off long-term history fetch (see
        history_sync.py::async_backfill_history), started from the
        web platform instead of the "Sync history" button in HA itself
        (button.py) — so the customer can do this with a single click in the web app,
        with explicit consent, without having to navigate to HA first.

        Only needs customer_integration_id: entity_ids and source are fetched by the
        coordinator from its own state (identical to what the HA button does)."""
        from .const import SOURCE_MODE_HA_ENTITY

        customer_integration_id = msg.get("customer_integration_id")
        coordinator = self._coordinators.get(customer_integration_id)
        if coordinator is None:
            log.warning("start_history_sync for unknown customer_integration_id=%s ignored", customer_integration_id)
            return
        if coordinator.source_mode != SOURCE_MODE_HA_ENTITY:
            log.warning("start_history_sync refused for %s: only supported for ha_entity", customer_integration_id)
            return
        log.info("start_history_sync received for %s, starting background task", customer_integration_id)
        self._hass.async_create_task(coordinator.async_start_backfill(self._queue))

    async def _handle_test_integration(self, msg: dict) -> None:
        from .enphase import test_connection_enphase
        from .homewizard_p1 import test_connection_p1
        from .homewizard_water import test_connection_water

        request_id = msg.get("request_id")
        integration_id = msg.get("integration_id")
        config = msg.get("config") or {}
        host = config.get("host")
        start = time.monotonic()
        try:
            if integration_id == "homewizard_p1":
                device_info = await test_connection_p1(self._session, host)
            elif integration_id == "homewizard_water":
                device_info = await test_connection_water(self._session, host)
            elif integration_id == "enphase":
                # Enphase needs more than just a host (Enlighten login),
                # so pass the full config instead of just the host.
                device_info = await test_connection_enphase(self._session, config)
            else:
                raise ValueError(f"Unknown integration for test: {integration_id}")
            await self._send({
                "type": "test_result", "request_id": request_id, "success": True,
                "response_ms": int((time.monotonic() - start) * 1000), "device": device_info,
            })
        except Exception as e:
            log.warning("test_integration for %s failed: %s", integration_id, e)
            await self._send({
                "type": "test_result", "request_id": request_id, "success": False,
                "response_ms": int((time.monotonic() - start) * 1000), "error": str(e),
            })

    async def refetch_config(self) -> bool:
        """Returns whether the fetch succeeded — __init__.py::async_setup_entry
        uses this to skip the cleanup round (_reconcile_ha_devices) on
        a failed/temporary network error, otherwise a brief
        outage at startup would incorrectly mark all devices/entities as
        orphaned and permanently remove them."""
        try:
            async with self._session.get(
                f"{PLATFORM_API_URL}/agent/config",
                headers={"X-Api-Key": self._token},
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                resp.raise_for_status()
                payload = await resp.json()
        except Exception as e:
            log.warning("fetching config failed: %s", e)
            return False
        await self._on_config(payload)
        return True

    async def _config_refresh_loop(self) -> None:
        while True:
            await asyncio.sleep(CONFIG_REFRESH_INTERVAL_S)
            await self.refetch_config()

    async def _send(self, payload: dict) -> bool:
        if not self._ws:
            return False
        try:
            await self._ws.send_json(payload)
            return True
        except Exception as e:
            log.warning("sending failed: %s", e)
            return False

    async def _readings_flush_loop(self) -> None:
        while True:
            await asyncio.sleep(self.flush_interval_s)
            try:
                await self._flush_readings()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                # Without this catch, a sqlite error (e.g. "database is
                # locked" during a concurrent backfill) would silently kill this
                # background task — the queue would then never drain again,
                # not even after a successful WS reconnect, because there's
                # simply nobody left running to drain it. Log and retry on the next
                # cycle instead of letting the task die.
                log.warning("flushing readings failed, will retry on the next cycle: %s", e)

    async def flush_now(self) -> None:
        """Public variant of _flush_readings() for the "Sync now"
        button (button.py) — sends buffered readings right away without waiting
        for the regular delivery interval."""
        await self._flush_readings()

    def set_flush_interval(self, seconds: int | None) -> None:
        if seconds and seconds > 0:
            self.flush_interval_s = seconds

    async def _flush_readings(self) -> None:
        """Drains the entire queue, in successive batches of
        _FLUSH_BATCH_LIMIT — not just one batch per interval tick. Stops
        as soon as a batch is smaller than the limit (queue empty) or as soon as a
        batch couldn't be sent (no connection — the rest then simply
        stays local until the next cycle instead of retrying in a hot loop
        without a connection)."""
        while True:
            sent, batch_size = await self._flush_one_batch()
            if batch_size == 0 or not sent or batch_size < _FLUSH_BATCH_LIMIT:
                return

    async def _flush_one_batch(self) -> tuple[bool, int]:
        rows = await self._hass.async_add_executor_job(self._queue.unsynced_readings, _FLUSH_BATCH_LIMIT)
        if not rows:
            return False, 0
        grouped: dict[tuple[str, str], dict] = {}
        ids_by_group: dict[tuple[str, str], list[int]] = {}
        for r in rows:
            key = (r["source"], r["timestamp"])
            entry = {"value": r["value"], "unit": r["unit"]}
            # device_class/friendly_name are only populated for readings from
            # an HA entity (ha_entity source_mode) — device_poll readings
            # leave them out, and the backend then falls back to its usual fixed
            # homewizard_p1 translation table for that source.
            if r["device_class"]:
                entry["device_class"] = r["device_class"]
            if r["friendly_name"]:
                entry["friendly_name"] = r["friendly_name"]
            grouped.setdefault(key, {})[r["metric"]] = entry
            ids_by_group.setdefault(key, []).append(r["id"])

        readings = [
            {"integration_id": source, "timestamp": ts, "data": data}
            for (source, ts), data in grouped.items()
        ]
        sent = await self._send({"channel": "data", "readings": readings})
        if not sent:
            # No WS connection — try REST as a fallback so a slow
            # reconnect doesn't let readings pile up unnecessarily.
            sent = await self._send_readings_rest(readings)
        if sent:
            all_ids = [i for ids in ids_by_group.values() for i in ids]
            await self._hass.async_add_executor_job(self._queue.mark_synced, all_ids)
            self.last_sync_at = datetime.now(timezone.utc)
            log.info("readings sent: %d item(s), %d measurement(s)", len(readings), len(rows))
        else:
            log.warning("readings NOT sent — remaining buffered locally (%d measurement(s))", len(rows))
        return bool(sent), len(rows)

    async def _send_readings_rest(self, readings: list[dict]) -> bool:
        try:
            async with self._session.post(
                f"{PLATFORM_API_URL}/agent/readings",
                headers={"X-Api-Key": self._token},
                json=readings,
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                return resp.status == 202
        except Exception as e:
            log.warning("REST fallback for readings failed: %s", e)
            return False

    async def _send_health(self) -> None:
        plugins = self._health_snapshot()
        sent = await self._send({
            "channel": "health",
            "agent_version": AGENT_VERSION,
            "uptime_s": int(time.monotonic() - self._started_at),
            "plugins": plugins,
        })
        if not sent:
            log.warning("health NOT sent (no WS connection)")

    async def _health_flush_loop(self) -> None:
        while True:
            try:
                await self._send_health()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("sending health failed, will retry on the next cycle: %s", e)
            await asyncio.sleep(HEALTH_FLUSH_INTERVAL_S)


def normalize_token(token: str) -> str:
    return token.strip()


def is_valid_token(token: str) -> bool:
    return token.startswith(AGENT_TOKEN_PREFIX)
