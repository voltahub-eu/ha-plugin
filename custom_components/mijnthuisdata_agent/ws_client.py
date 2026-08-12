"""Persistente WS-verbinding met het platform — poort van
mtd-agent/core/sync.py::SyncClient, aangepast voor HA's async event loop en
de queue.py-gebaseerde durable buffer (i.p.v. mtd-agent's eigen sqlite-module).

Store-then-flush-then-mark: elke collect()-cyclus schrijft eerst naar
queue.py (synced=0), een periodieke flush leest de nog niet-verzonden rijen,
verstuurt ze, en markeert pas als synced na een bevestigde send — een
weggevallen verbinding laat rijen simpelweg onsynced voor de volgende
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

# Moet gelijk zijn aan queue.py::unsynced_readings()'s standaard-limit — expliciet
# meegeven i.p.v. op die default te vertrouwen, zodat de "is dit de laatste,
# kleinere batch"-check in _flush_readings() hieronder altijd klopt, ook als
# die default ooit verandert.
_FLUSH_BATCH_LIMIT = 500


class MijnThuisDataAgentWsClient:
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
        # Referentie naar entry_data["coordinators"] (zelfde dict-object dat
        # __init__.py bij elke configpush muteert) — voor het op afstand
        # starten van een history-sync per customer_integration_id, zie
        # _handle_message()'s "start_history_sync". Geen kopie: moet altijd
        # de actuele set coordinators zien, ook als die na constructie van
        # deze client nog wijzigt.
        self._coordinators = coordinators if coordinators is not None else {}
        # Aanroepen zodra de WS-verbinding daadwerkelijk geauthenticeerd is —
        # gebruikt om discovery.report_all() pas te versturen als er echt een
        # open socket is (vóór dit moment gaat elk _send() stil verloren, zie
        # _send()'s `if not self._ws: return False`).
        self._on_connected = on_connected
        self._session = async_get_clientsession(hass)
        self._ws: aiohttp.ClientWebSocketResponse | None = None
        self._started_at = time.monotonic()
        self.authenticated = False
        self.auth_error: str | None = None
        self.device_id: str | None = None
        # Voor de Repairs-waarschuwing (zie __init__.py::_check_repairs) —
        # sinds wanneer de verbinding weg is, zodat een korte reconnect-blip
        # (WS_RECONNECT_DELAY_S=10s) geen onnodige melding geeft, alleen een
        # langdurig probleem.
        self.disconnected_since: datetime | None = None
        self._tasks: list[asyncio.Task] = []
        # Overschreven door delivery_interval_seconds uit de configpush (platform-
        # instelbaar via de "Aanlevering aan server"-kaart op de device-pagina) —
        # READINGS_FLUSH_INTERVAL_S blijft de fallback zolang er nog geen config is.
        self.flush_interval_s = READINGS_FLUSH_INTERVAL_S
        # Voor de statussensoren (zie sensor.py) — laatst geslaagde
        # verzending van readings, los van of er op dit moment iets te
        # versturen valt.
        self.last_sync_at: datetime | None = None

    def set_on_connected(self, callback: Callable[[], Awaitable[None]]) -> None:
        self._on_connected = callback

    def start(self) -> None:
        self._tasks = [
            self._hass.async_create_background_task(self._connection_loop(), "mijnthuisdata_agent-ws-connection"),
            self._hass.async_create_background_task(self._readings_flush_loop(), "mijnthuisdata_agent-readings-flush"),
            self._hass.async_create_background_task(self._health_flush_loop(), "mijnthuisdata_agent-health-flush"),
            self._hass.async_create_background_task(self._config_refresh_loop(), "mijnthuisdata_agent-config-refresh"),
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
                    log.debug("WS-handshake gelukt, wacht op authenticatie-bevestiging")
                    async for msg in ws:
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            await self._handle_message(json.loads(msg.data))
                        elif msg.type in (aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSED):
                            break
                    if not self.authenticated and not self.auth_error:
                        self.auth_error = "Verbinding verbroken vóór authenticatie-bevestiging"
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("WS-verbinding mislukt/verbroken: %s — herverbinden over %ss", e, WS_RECONNECT_DELAY_S)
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
            log.info("verbonden en geauthenticeerd bij platform (device_id=%s)", self.device_id)
            await self._send_health()
            # Wachtrij meteen proberen leeg te trekken zodra er een
            # verbinding is, i.p.v. te wachten op het eerste reguliere
            # flush-interval — anders blijft een backlog die tijdens een
            # herstart/storing is opgebouwd tot 30s onnodig staan wachten
            # ondanks een al werkende verbinding.
            try:
                await self._flush_readings()
            except Exception as e:
                log.warning("flush direct na verbinden mislukt, probeert reguliere cyclus opnieuw: %s", e)
            if self._on_connected:
                await self._on_connected()
            return
        if msg_type == "error":
            self.auth_error = msg.get("detail") or "onbekende fout"
            self.authenticated = False
            log.error("authenticatie bij platform mislukt: %s", self.auth_error)
            return

        channel = msg.get("channel")
        if channel == "config":
            plugins = msg.get("plugins", msg.get("integrations", []))
            log.info("config ontvangen: %d plugin(s)", len(plugins))
            await self._on_config(msg)
        elif channel == "command":
            command_id = msg.get("id") or msg.get("request_id")
            log.info("command ontvangen (niet ondersteund door deze agent-variant): id=%s", command_id)
            await self._send({"channel": "ack", "command_id": command_id, "status": "unsupported"})
        elif msg_type == "config_update":
            log.info("config_update-signaal ontvangen, config opnieuw ophalen")
            await self.refetch_config()
        elif msg_type == "flush_now":
            log.info("flush_now ontvangen, stuur gebufferde readings direct door")
            await self._flush_readings()
        elif msg_type == "start_history_sync":
            await self._handle_start_history_sync(msg)
        elif msg_type == "test_integration":
            # Vereist vóór het platform een homewizard_p1/water sub-integratie
            # laat opslaan (_require_recent_passing_test in
            # app/integrations/router.py) — platform stuurt dit via
            # ws_manager.request() en wacht op een {"type":"test_result",...}
            # antwoord met hetzelfde request_id (zie mtd-agent/core/
            # sync.py::_handle_test_integration voor het Pi-equivalent).
            await self._handle_test_integration(msg)
        # msg_type == "update" (OTA van de agent-kern) is niet van toepassing op
        # een HA-integratie — updates lopen via HACS/HA zelf, geen actie hier.

    async def _handle_start_history_sync(self, msg: dict) -> None:
        """Op afstand getriggerde eenmalige long-term-historie-ophaal (zie
        history_sync.py::async_backfill_history), gestart vanuit het
        webplatform i.p.v. de "Geschiedenis synchroniseren"-knop in HA zelf
        (button.py) — zodat de klant dit met één klik in de webapp kan doen,
        met expliciete toestemming, zonder eerst naar HA te hoeven navigeren.

        Alleen customer_integration_id nodig: entity_ids en source haalt de
        coordinator uit zijn eigen state (identiek aan wat de HA-knop doet)."""
        from .const import SOURCE_MODE_HA_ENTITY

        customer_integration_id = msg.get("customer_integration_id")
        coordinator = self._coordinators.get(customer_integration_id)
        if coordinator is None:
            log.warning("start_history_sync voor onbekende customer_integration_id=%s genegeerd", customer_integration_id)
            return
        if coordinator.source_mode != SOURCE_MODE_HA_ENTITY:
            log.warning("start_history_sync geweigerd voor %s: alleen ondersteund bij ha_entity", customer_integration_id)
            return
        log.info("start_history_sync ontvangen voor %s, start achtergrondtaak", customer_integration_id)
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
                # Enphase heeft meer dan alleen een host nodig (Enlighten-login),
                # dus de volledige config i.p.v. alleen host doorgeven.
                device_info = await test_connection_enphase(self._session, config)
            else:
                raise ValueError(f"Onbekende integratie voor test: {integration_id}")
            await self._send({
                "type": "test_result", "request_id": request_id, "success": True,
                "response_ms": int((time.monotonic() - start) * 1000), "device": device_info,
            })
        except Exception as e:
            log.warning("test_integration voor %s mislukt: %s", integration_id, e)
            await self._send({
                "type": "test_result", "request_id": request_id, "success": False,
                "response_ms": int((time.monotonic() - start) * 1000), "error": str(e),
            })

    async def refetch_config(self) -> bool:
        """Geeft terug of het ophalen gelukt is — __init__.py::async_setup_entry
        gebruikt dit om de opruimronde (_reconcile_ha_devices) over te slaan
        bij een mislukte/tijdelijke netwerkfout, anders zou een kortstondige
        storing bij het opstarten alle apparaten/entiteiten ten onrechte als
        verweesd bestempelen en definitief verwijderen."""
        try:
            async with self._session.get(
                f"{PLATFORM_API_URL}/agent/config",
                headers={"X-Api-Key": self._token},
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                resp.raise_for_status()
                payload = await resp.json()
        except Exception as e:
            log.warning("config ophalen mislukt: %s", e)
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
            log.warning("versturen mislukt: %s", e)
            return False

    async def _readings_flush_loop(self) -> None:
        while True:
            await asyncio.sleep(self.flush_interval_s)
            try:
                await self._flush_readings()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                # Zonder deze vangst doodt een sqlite-fout (bv. "database is
                # locked" tijdens een gelijktijdige backfill) deze
                # achtergrondtaak stil — de wachtrij loopt dan nooit meer leeg,
                # ook niet na een geslaagde WS-herverbinding, want er draait
                # simpelweg niemand meer om 'm te legen. Loggen en volgende
                # cyclus opnieuw proberen in plaats van de taak te laten sterven.
                log.warning("flush van readings mislukt, probeer volgende cyclus opnieuw: %s", e)

    async def flush_now(self) -> None:
        """Publieke variant van _flush_readings() voor de "Nu synchroniseren"
        -knop (button.py) — stuurt gebufferde readings direct door zonder op
        het reguliere aanlevering-interval te wachten."""
        await self._flush_readings()

    def set_flush_interval(self, seconds: int | None) -> None:
        if seconds and seconds > 0:
            self.flush_interval_s = seconds

    async def _flush_readings(self) -> None:
        """Maakt de hele wachtrij leeg, in opeenvolgende batches van
        _FLUSH_BATCH_LIMIT — niet slechts één batch per interval-tik. Stopt
        zodra een batch kleiner is dan de limiet (queue leeg) of zodra een
        batch niet verstuurd kon worden (geen verbinding — de rest blijft dan
        gewoon lokaal staan tot de volgende cyclus i.p.v. in een hot loop te
        blijven proberen zonder verbinding)."""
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
            # device_class/friendly_name zijn alleen gevuld voor readings uit
            # een HA-entiteit (ha_entity source_mode) — device_poll-readings
            # laten ze weg, de backend gebruikt dan zoals altijd de vaste
            # homewizard_p1-vertaaltabel voor die bron.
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
            # Geen WS-verbinding — probeer REST als fallback zodat een trage
            # reconnect geen readings onnodig lang laat opstapelen.
            sent = await self._send_readings_rest(readings)
        if sent:
            all_ids = [i for ids in ids_by_group.values() for i in ids]
            await self._hass.async_add_executor_job(self._queue.mark_synced, all_ids)
            self.last_sync_at = datetime.now(timezone.utc)
            log.info("readings verstuurd: %d item(s), %d meting(en)", len(readings), len(rows))
        else:
            log.warning("readings NIET verstuurd — blijven lokaal gebufferd (%d meting(en))", len(rows))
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
            log.warning("REST-fallback voor readings mislukt: %s", e)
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
            log.warning("health NIET verstuurd (geen WS-verbinding)")

    async def _health_flush_loop(self) -> None:
        while True:
            try:
                await self._send_health()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("versturen health mislukt, probeer volgende cyclus opnieuw: %s", e)
            await asyncio.sleep(HEALTH_FLUSH_INTERVAL_S)


def normalize_token(token: str) -> str:
    return token.strip()


def is_valid_token(token: str) -> bool:
    return token.startswith(AGENT_TOKEN_PREFIX)
