"""Eén coordinator per geconfigureerde HomeWizard sub-integratie. source_mode
("device_poll" | "ha_entity") wordt door het platform bepaald (zie
discovery.py) en komt binnen via de plugin_sync-configpush — niet lokaal
gekozen. Beide modi komen uit bij dezelfde handler: (a) update coordinator-
data voor de sensor-entiteiten, (b) schrijf naar queue.py's ReadingQueue,
(c) onthoud de laatste status voor de eerstvolgende health-send."""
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


class MijnThuisDataAgentPollCoordinator(DataUpdateCoordinator):
    """Eén instantie per customer_integration_id. In device_poll-modus pollt
    hij zelf op zijn poll_interval; in ha_entity-modus levert hij geen eigen
    updates — de HaSourceDiscovery-subscriptie duwt readings binnen via
    ingest_reading() zodra de gekoppelde HA-entiteit van waarde verandert."""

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
        # Volledige sub-integratieconfig (bv. Enphase's username/password/serial,
        # naast host) — nodig voor collectors die meer dan alleen een host nodig
        # hebben. _collector_cache is een per-coordinator scratchdict die zo'n
        # collector zelf kan gebruiken om iets vast te houden tussen polls (bv.
        # het Enlighten-JWT-token, zie enphase.py::collect_enphase) — de HA-agent
        # heeft geen eigen database, dus dit overleeft alleen de coordinator zelf,
        # niet een HA-herstart.
        self.config = config or {}
        self._collector_cache: dict = {}
        # Weergavenaam voor de HA-devicekaart (sensor.py) — de menselijke
        # catalogusnaam van het platform (bv. "HomeWizard P1 Meter") i.p.v.
        # de technische integration_id, plus de instantienaam tussen haakjes
        # zodat meerdere koppelingen van hetzelfde type uit elkaar te houden
        # zijn (zie app/routers/agent.py::_build_config_payload voor de
        # velden integration_name/name die dit invullen).
        self.integration_name = integration_name or integration_id
        self.instance_label = instance_label
        self._queue = queue
        self._session = async_get_clientsession(hass)
        self._on_reading_stored = on_reading_stored
        self.last_reading_at: datetime | None = None
        self.last_error: str | None = None
        # Bijgehouden door __init__.py::_apply_config_impl zodat bij een
        # gewijzigde entity_ids-lijst (bv. na een discovery-fix) de oude,
        # niet meer gewenste abonnementen (zie discovery.py::subscribe_entities)
        # ook echt opgezegd worden i.p.v. op de achtergrond te blijven hangen.
        self.subscribed_entity_ids: set[str] = set()
        # Status van de "Geschiedenis synchroniseren"-knop (button.py) — alleen
        # relevant voor ha_entity, zie async_start_backfill().
        self.backfill_status: str | None = None
        self._backfill_running = False

        update_interval = (
            timedelta(seconds=poll_interval_s or DEFAULT_POLL_INTERVAL_S)
            if source_mode == SOURCE_MODE_DEVICE_POLL else None
        )
        super().__init__(
            hass, log, name=f"mijnthuisdata_agent_{integration_id}_{customer_integration_id}",
            update_interval=update_interval,
        )

    async def _async_update_data(self) -> dict[str, float]:
        if self.source_mode != SOURCE_MODE_DEVICE_POLL:
            return self.data or {}
        collector = _COLLECTORS.get(self.integration_id)
        if not collector or not self.host:
            raise UpdateFailed(f"Geen collector/host voor {self.integration_id}")
        try:
            readings = await collector(self._session, self.device_id, self.host,
                                        self.config, self._collector_cache)
        except Exception as e:
            self.last_error = str(e)
            raise UpdateFailed(str(e)) from e

        await self.ingest_readings(readings)
        return {r.metric: r.value for r in readings}

    async def ingest_readings(self, readings: list[Reading]) -> None:
        """Gedeeld pad voor beide bronmodi: schrijft naar de durable queue en
        werkt de coordinator-data bij voor de sensor-entiteiten."""
        for r in readings:
            await self.hass.async_add_executor_job(
                self._queue.store_reading, r.device_id, r.metric, r.value, r.unit,
                r.direction, r.source, r.timestamp.isoformat(), r.device_class, r.friendly_name,
            )
        self.last_reading_at = datetime.now(timezone.utc)
        self.last_error = None
        if readings:
            # Samenvoegen i.p.v. vervangen — in ha_entity-modus komt hier per
            # aanroep vaak maar één reading binnen (één state_changed-event per
            # keer). async_set_updated_data(...) zou dan de hele dataset
            # overschrijven met alleen die ene metric, waardoor alle andere
            # sensor-entiteiten van dit apparaat tijdelijk "Onbekend" tonen
            # totdat hún entiteit toevallig ook een keer verandert.
            merged = {**(self.data or {}), **{r.metric: r.value for r in readings}}
            self.async_set_updated_data(merged)
        if self._on_reading_stored:
            self._on_reading_stored()

    async def async_start_backfill(self, queue: ReadingQueue) -> None:
        """Start de eenmalige geschiedenis-terugvulling (history_sync.py) op
        de achtergrond — async_press() van de knop (button.py) mag niet zelf
        wachten tot dit klaar is. Alleen zinvol bij ha_entity (zie module-
        docstring van history_sync.py); button.py maakt de knop dan ook
        alleen voor die koppelingen aan, maar de guard hier voorkomt ook per
        ongeluk misbruik als dat ooit verandert. Haalt uitsluitend long-term
        statistics op (geen dag-instelling meer nodig) — duurt doorgaans
        hooguit enkele seconden, dus geen aparte voortgangsrapportage."""
        if self.source_mode != SOURCE_MODE_HA_ENTITY:
            log.warning("backfill geweigerd voor %s: alleen ondersteund bij ha_entity", self.customer_integration_id)
            return
        if self._backfill_running:
            log.info("backfill voor %s loopt al, nieuwe aanvraag genegeerd", self.customer_integration_id)
            return

        self._backfill_running = True
        self.backfill_status = "bezig: long-term historie ophalen"
        self.async_update_listeners()

        try:
            entity_ids = sorted(self.subscribed_entity_ids)
            count = await async_backfill_history(
                self.hass, queue, self.device_id, self.integration_id, entity_ids,
            )
            self.backfill_status = f"voltooid: {count} metingen ({datetime.now(timezone.utc).isoformat()})"
        except Exception as e:
            log.error("backfill voor %s mislukt: %s", self.customer_integration_id, e)
            self.backfill_status = f"mislukt: {e}"
            # Ook naar last_error, want dat is wat de "Laatste fout"-sensor
            # (sensor.py) en health_status() uitlezen — backfill_status alleen
            # zorgde ervoor dat een mislukte backfill (bv. "database is
            # locked") in de app onzichtbaar bleef terwijl sync al uren stuk was.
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
