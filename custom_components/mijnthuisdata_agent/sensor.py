"""Eén sensor-entiteit per metric per sub-integratie. device_class/
state_class/unit worden afgeleid uit de metric-naam via een kleine
mapping-tabel voor bekende HomeWizard-velden — mtd-agent zelf heeft dit niet
nodig (die kent geen HA device classes), maar hier is het nodig om de agent
ook lokaal in HA bruikbaar te maken, niet alleen als doorstuurder naar de
cloud."""
from __future__ import annotations

from datetime import timedelta

from homeassistant.components.sensor import SensorDeviceClass, SensorEntity, SensorStateClass
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import UnitOfEnergy, UnitOfPower, UnitOfVolume
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.entity import DeviceInfo, EntityCategory
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.update_coordinator import CoordinatorEntity

from .binary_sensor import agent_device_info
from .const import DOMAIN, SOURCE_MODE_HA_ENTITY
from .coordinator import MijnThuisDataAgentPollCoordinator
from .pv_forecast import PvForecastCoordinator
from .pv_helpers import (
    get_current_hour_production, get_current_production, get_next_hour_production,
    get_remaining_production, index_by_quarter, peak_quarter_ts,
)
from .price_forecast import PriceCoordinator
from .price_helpers import (
    current_price, day_by_date, day_stats, future_points, intervals_priced_equal_or_lower,
    next_price, pct_of_max, previous_price,
)
from .queue import ReadingQueue
from .ws_client import MijnThuisDataAgentWsClient
from homeassistant.util import dt as dt_util

# (metric-suffix, device_class, state_class, unit) — eerste match wint.
_METRIC_CLASS_TABLE: list[tuple[str, SensorDeviceClass | None, SensorStateClass | None, str | None]] = [
    ("_power_w", SensorDeviceClass.POWER, SensorStateClass.MEASUREMENT, UnitOfPower.WATT),
    ("_kwh", SensorDeviceClass.ENERGY, SensorStateClass.TOTAL_INCREASING, UnitOfEnergy.KILO_WATT_HOUR),
    ("_m3", SensorDeviceClass.WATER, SensorStateClass.TOTAL_INCREASING, UnitOfVolume.CUBIC_METERS),
]


def _infer_class(metric: str) -> tuple[SensorDeviceClass | None, SensorStateClass | None, str | None]:
    for suffix, device_class, state_class, unit in _METRIC_CLASS_TABLE:
        if metric.endswith(suffix):
            return device_class, state_class, unit
    return None, None, None


def _instance_device_info(coordinator: MijnThuisDataAgentPollCoordinator) -> DeviceInfo:
    """Gedeeld HA-apparaat per sub-integratie-instantie (identifiers op
    customer_integration_id) — alle sensoren van dezelfde koppeling (metric-
    sensoren, statussensor, wachtrij/aantal/laatste-meting) groeperen zo
    onder één apparaat, ongeacht bronmodus."""
    device_name = coordinator.integration_name
    if coordinator.instance_label and coordinator.instance_label != device_name:
        device_name = f"{device_name} ({coordinator.instance_label})"
    return DeviceInfo(
        identifiers={(DOMAIN, coordinator.customer_integration_id)},
        name=device_name,
        manufacturer="HomeWizard",
    )


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry, async_add_entities: AddEntitiesCallback) -> None:
    entry_data = hass.data[DOMAIN][entry.entry_id]
    entities: list[MijnThuisDataAgentSensor] = []
    known_metrics: dict[str, set[str]] = {}

    for coord in entry_data["coordinators"].values():
        # ha_entity-modus hergebruikt een al-bestaande HA-entiteit (bv. HA's
        # officiële Enphase Envoy-integratie) — een losse kopie-sensor per
        # metric is pure duplicatie: de bron is al zichtbaar/bruikbaar in HA
        # zelf, en de doorstroom naar het platform loopt sowieso al via
        # discovery.py's abonnement, niet via deze entiteiten. Wél nog een
        # eigen apparaat + één statussensor (zie
        # MijnThuisDataAgentHaEntityStatusSensor) — zonder dat is er in HA
        # zelf niet te zien wélke koppelingen actief zijn en welke bron-
        # entiteiten ze precies volgen.
        if coord.source_mode == SOURCE_MODE_HA_ENTITY:
            entities.append(MijnThuisDataAgentHaEntityStatusSensor(coord))
        else:
            metrics = list((coord.data or {}).keys())
            known_metrics[coord.customer_integration_id] = set(metrics)
            for metric in metrics:
                entities.append(MijnThuisDataAgentSensor(coord, metric))
        # Onderstaande gelden voor beide bronmodi — geven per instantie
        # inzicht zonder naar het platform te hoeven gaan.
        entities.append(MijnThuisDataAgentModeSensor(coord))
        entities.append(MijnThuisDataAgentInstanceQueueSensor(coord, entry_data["queue"]))
        entities.append(MijnThuisDataAgentMeterCountSensor(coord))
        entities.append(MijnThuisDataAgentLastReadingSensor(coord))

    async_add_entities(entities)

    @callback
    def _add_new_metrics() -> None:
        new_entities = []
        for coord in entry_data["coordinators"].values():
            if coord.source_mode == SOURCE_MODE_HA_ENTITY:
                continue
            seen = known_metrics.setdefault(coord.customer_integration_id, set())
            for metric in (coord.data or {}).keys():
                if metric in seen:
                    continue
                seen.add(metric)
                new_entities.append(MijnThuisDataAgentSensor(coord, metric))
        if new_entities:
            async_add_entities(new_entities)

    for coord in entry_data["coordinators"].values():
        coord.async_add_listener(_add_new_metrics)

    # Agent-brede statussensoren (los van sub-integraties) — geven inzicht
    # in de gezondheid van de koppeling zelf zonder naar het platform te
    # hoeven gaan (zie plan: async-strolling-island.md, Fase 1).
    async_add_entities([
        MijnThuisDataAgentLastSyncSensor(entry, entry_data["ws_client"]),
        MijnThuisDataAgentQueueSensor(entry, entry_data["queue"]),
        MijnThuisDataAgentLastErrorSensor(entry, entry_data["ws_client"]),
    ])

    # PV-forecast: totaal-sensor (ook de bron voor energy.py::async_get_solar_forecast)
    # + per PV-string een eigen sensor. Strings kunnen op elk moment bijkomen/
    # verdwijnen aan platform-kant, dus nieuwe string-ids worden via de
    # coordinator-listener alsnog toegevoegd (zelfde patroon als
    # _add_new_metrics hierboven voor sub-integratie-metrics).
    # Uit te zetten door de klant via het platform (devices.pv_forecast_sensors_enabled,
    # zie _apply_config_impl in __init__.py) — dan komen deze sensoren hier niet eens bij.
    if entry_data.get("pv_forecast_enabled", True):
        pv_coordinator: PvForecastCoordinator = entry_data["pv_forecast_coordinator"]
        known_pv_strings: set[str] = set()

        def _pv_entities_for_new_strings() -> list[MijnThuisDataAgentPvStringSensor]:
            new_entities = []
            for string_id, name in _known_pv_strings(pv_coordinator).items():
                if string_id in known_pv_strings:
                    continue
                known_pv_strings.add(string_id)
                new_entities.append(MijnThuisDataAgentPvStringSensor(pv_coordinator, entry, string_id, name))
            return new_entities

        async_add_entities([
            MijnThuisDataAgentPvTotalSensor(pv_coordinator, entry),
            MijnThuisDataAgentPvNowSensor(pv_coordinator, entry),
            MijnThuisDataAgentPvThisHourSensor(pv_coordinator, entry),
            MijnThuisDataAgentPvNextHourSensor(pv_coordinator, entry),
            MijnThuisDataAgentPvRemainingTodaySensor(pv_coordinator, entry),
            MijnThuisDataAgentPvTomorrowSensor(pv_coordinator, entry),
            MijnThuisDataAgentPvPeakTimeTodaySensor(pv_coordinator, entry),
            MijnThuisDataAgentPvPeakTimeTomorrowSensor(pv_coordinator, entry),
        ])
        async_add_entities(_pv_entities_for_new_strings())

        @callback
        def _add_new_pv_strings() -> None:
            new_entities = _pv_entities_for_new_strings()
            if new_entities:
                async_add_entities(new_entities)

        pv_coordinator.async_add_listener(_add_new_pv_strings)

    # Dynamische stroom-/gasprijzen — twee "apparaten" (Energieprijzen/Gasprijzen).
    # Uit te zetten via devices.price_sensors_enabled, zelfde mechanisme als hierboven.
    if entry_data.get("price_sensors_enabled", True):
        price_coordinator: PriceCoordinator = entry_data["price_coordinator"]
        async_add_entities(_build_price_entities(price_coordinator, entry))


class MijnThuisDataAgentSensor(CoordinatorEntity[MijnThuisDataAgentPollCoordinator], SensorEntity):
    _attr_has_entity_name = True

    def __init__(self, coordinator: MijnThuisDataAgentPollCoordinator, metric: str) -> None:
        super().__init__(coordinator)
        self._metric = metric
        self._attr_unique_id = f"{coordinator.customer_integration_id}_{metric}"
        self._attr_name = metric
        device_class, state_class, unit = _infer_class(metric)
        self._attr_device_class = device_class
        self._attr_state_class = state_class
        self._attr_native_unit_of_measurement = unit
        self._attr_device_info = _instance_device_info(coordinator)

    @property
    def native_value(self):
        return (self.coordinator.data or {}).get(self._metric)


class MijnThuisDataAgentHaEntityStatusSensor(CoordinatorEntity[MijnThuisDataAgentPollCoordinator], SensorEntity):
    """Eén samenvattende sensor per ha_entity-koppeling — toont of de
    koppeling actief is en welke bron-entiteiten precies gevolgd worden,
    zonder voor elke gevolgde metric een eigen kopie-entiteit aan te maken
    (zie async_setup_entry hierboven). Geeft zo toch inzicht in HA zelf in
    wélke sub-integraties actief zijn, wat vóór het verwijderen van de
    kopie-sensoren wel vanzelf duidelijk was."""
    _attr_has_entity_name = True
    _attr_name = "Status"
    _attr_icon = "mdi:link-variant"

    def __init__(self, coordinator: MijnThuisDataAgentPollCoordinator) -> None:
        super().__init__(coordinator)
        self._attr_unique_id = f"{coordinator.customer_integration_id}_status"
        self._attr_device_info = _instance_device_info(coordinator)

    @property
    def native_value(self) -> str:
        return "actief" if self.coordinator.subscribed_entity_ids else "geen entiteiten gevonden"

    @property
    def extra_state_attributes(self) -> dict:
        entity_ids = sorted(self.coordinator.subscribed_entity_ids)
        return {
            "gevolgde_entiteiten": entity_ids,
            "aantal": len(entity_ids),
            # Voortgang/resultaat van de "Geschiedenis synchroniseren"-knop
            # (button.py::MijnThuisDataAgentHistorySyncButton) — None zolang
            # die nog nooit is ingedrukt.
            "geschiedenis_sync": self.coordinator.backfill_status,
        }


class MijnThuisDataAgentModeSensor(CoordinatorEntity[MijnThuisDataAgentPollCoordinator], SensorEntity):
    """Toont per instantie hoe de meting binnenkomt — rechtstreeks gepolld
    (agent bevraagt zelf het apparaat) of overgenomen van een al-bestaande
    HA-integratie (ha_entity). Los van de "Status"-sensor (die alleen bij
    ha_entity bestaat) zodat dit voor élke koppeling zichtbaar is, ook
    device_poll — dat maakt in HA zelf meteen duidelijk welk gedrag (en welke
    knoppen, zoals geschiedenis-sync) van toepassing zijn."""
    _attr_has_entity_name = True
    _attr_name = "Uitleesmethode"
    _attr_icon = "mdi:swap-horizontal"
    _attr_device_class = SensorDeviceClass.ENUM
    _attr_options = ["pollen", "bron_plugin"]

    def __init__(self, coordinator: MijnThuisDataAgentPollCoordinator) -> None:
        super().__init__(coordinator)
        self._attr_unique_id = f"{coordinator.customer_integration_id}_mode"
        self._attr_device_info = _instance_device_info(coordinator)

    @property
    def native_value(self) -> str:
        return "bron_plugin" if self.coordinator.source_mode == SOURCE_MODE_HA_ENTITY else "pollen"

    @property
    def extra_state_attributes(self) -> dict:
        if self.coordinator.source_mode == SOURCE_MODE_HA_ENTITY:
            omschrijving = "Overgenomen van een al-bestaande Home Assistant-integratie (geen eigen bevraging van het apparaat)."
        else:
            omschrijving = "De agent bevraagt zelf rechtstreeks het apparaat, op het ingestelde interval."
        return {"omschrijving": omschrijving}


class MijnThuisDataAgentInstanceQueueSensor(SensorEntity):
    """Aantal nog niet naar het platform verzonden readings van déze
    instantie — zelfde idee als de agent-brede "Wachtrij"-sensor
    (MijnThuisDataAgentQueueSensor), maar gefilterd per integration_id i.p.v.
    de hele lokale wachtrij in één keer. Let op: de wachtrij slaat alleen
    integration_id op, geen customer_integration_id — bij twee instanties van
    dezelfde integratie op één device (bv. twee HomeWizard Watermeters) telt
    dit dus de wachtrij van beide samen, niet per instantie apart."""
    _attr_has_entity_name = True
    _attr_name = "Wachtrij"
    _attr_state_class = SensorStateClass.MEASUREMENT
    _attr_native_unit_of_measurement = "readings"
    _attr_should_poll = True
    _attr_entity_category = EntityCategory.DIAGNOSTIC

    def __init__(self, coordinator: MijnThuisDataAgentPollCoordinator, queue: ReadingQueue) -> None:
        self._coordinator = coordinator
        self._queue = queue
        self._attr_unique_id = f"{coordinator.customer_integration_id}_queue_backlog"
        self._attr_device_info = _instance_device_info(coordinator)

    async def async_update(self) -> None:
        self._count = await self.hass.async_add_executor_job(
            self._queue.count_unsynced_by_source, self._coordinator.integration_id
        )

    @property
    def native_value(self):
        return getattr(self, "_count", None)


class MijnThuisDataAgentMeterCountSensor(CoordinatorEntity[MijnThuisDataAgentPollCoordinator], SensorEntity):
    """Aantal meters/entiteiten dat deze instantie momenteel uitleest — bij
    ha_entity het aantal geabonneerde bron-entiteiten, bij device_poll het
    aantal velden dat de laatste poll heeft opgeleverd."""
    _attr_has_entity_name = True
    _attr_name = "Aantal meters"
    _attr_state_class = SensorStateClass.MEASUREMENT
    _attr_native_unit_of_measurement = "meters"
    _attr_entity_category = EntityCategory.DIAGNOSTIC

    def __init__(self, coordinator: MijnThuisDataAgentPollCoordinator) -> None:
        super().__init__(coordinator)
        self._attr_unique_id = f"{coordinator.customer_integration_id}_meter_count"
        self._attr_device_info = _instance_device_info(coordinator)

    @property
    def native_value(self) -> int:
        if self.coordinator.source_mode == SOURCE_MODE_HA_ENTITY:
            return len(self.coordinator.subscribed_entity_ids)
        return len(self.coordinator.data or {})


class MijnThuisDataAgentLastReadingSensor(CoordinatorEntity[MijnThuisDataAgentPollCoordinator], SensorEntity):
    """Tijdstip van de laatste ontvangen meting van déze instantie — bij
    ha_entity dus het moment waarop een van de gevolgde bron-entiteiten voor
    het laatst daadwerkelijk veranderde (coordinator.last_reading_at wordt
    bij elke ingest_readings()-aanroep bijgewerkt, zie coordinator.py)."""
    _attr_has_entity_name = True
    _attr_name = "Laatste meting"
    _attr_device_class = SensorDeviceClass.TIMESTAMP
    _attr_entity_category = EntityCategory.DIAGNOSTIC

    def __init__(self, coordinator: MijnThuisDataAgentPollCoordinator) -> None:
        super().__init__(coordinator)
        self._attr_unique_id = f"{coordinator.customer_integration_id}_last_reading"
        self._attr_device_info = _instance_device_info(coordinator)

    @property
    def native_value(self):
        return self.coordinator.last_reading_at


class MijnThuisDataAgentLastSyncSensor(SensorEntity):
    """Tijdstip van de laatst geslaagde verzending naar het platform —
    onverwacht lang geleden is een vroeg signaal dat er iets mis is, zonder
    dat je daarvoor het platform hoeft te checken."""
    _attr_has_entity_name = True
    _attr_name = "Laatste synchronisatie"
    _attr_device_class = SensorDeviceClass.TIMESTAMP
    _attr_should_poll = True

    def __init__(self, entry: ConfigEntry, ws_client: MijnThuisDataAgentWsClient) -> None:
        self._ws_client = ws_client
        self._attr_unique_id = f"{entry.entry_id}_last_sync"
        self._attr_device_info = agent_device_info(entry)

    @property
    def native_value(self):
        return self._ws_client.last_sync_at


class MijnThuisDataAgentQueueSensor(SensorEntity):
    """Aantal nog niet naar het platform verzonden readings — loopt dit
    onverwacht op (i.p.v. rond 0 te schommelen), dan lukt het versturen niet
    meer (WS weg, platform onbereikbaar) terwijl lokaal wel gewoon gemeten
    wordt."""
    _attr_has_entity_name = True
    _attr_name = "Wachtrij"
    _attr_state_class = SensorStateClass.MEASUREMENT
    _attr_native_unit_of_measurement = "readings"
    _attr_should_poll = True

    def __init__(self, entry: ConfigEntry, queue: ReadingQueue) -> None:
        self._queue = queue
        self._attr_unique_id = f"{entry.entry_id}_queue_backlog"
        self._attr_device_info = agent_device_info(entry)

    async def async_update(self) -> None:
        self._count = await self.hass.async_add_executor_job(self._queue.count_unsynced)

    @property
    def native_value(self):
        return getattr(self, "_count", None)


class MijnThuisDataAgentLastErrorSensor(SensorEntity):
    """Laatste bekende authenticatie-/verbindingsfout — leeg zolang alles
    goed gaat. Aparte sensor i.p.v. alleen een attribuut, zodat je 'm
    makkelijk in een dashboard/automatisering kunt gebruiken."""
    _attr_has_entity_name = True
    _attr_name = "Laatste fout"
    _attr_should_poll = True

    def __init__(self, entry: ConfigEntry, ws_client: MijnThuisDataAgentWsClient) -> None:
        self._ws_client = ws_client
        self._attr_unique_id = f"{entry.entry_id}_last_error"
        self._attr_device_info = agent_device_info(entry)

    @property
    def native_value(self):
        return self._ws_client.auth_error or "Geen"


def _known_pv_strings(coordinator: PvForecastCoordinator) -> dict[str, str]:
    """string_id -> naam, uit de meest recente 'vandaag'-forecast (voor
    weten welke per-string sensoren horen te bestaan)."""
    today = (coordinator.data or {}).get("today")
    if not today:
        return {}
    return {sid: s["name"] for sid, s in today.get("pv_strings", {}).items()}


def _pv_device_info(entry: ConfigEntry) -> DeviceInfo:
    return DeviceInfo(
        identifiers={(DOMAIN, f"{entry.entry_id}_pv")},
        name="MijnThuisData Agent - Solar Forecast",
        manufacturer="MijnThuisData",
    )


class MijnThuisDataAgentPvTotalSensor(CoordinatorEntity[PvForecastCoordinator], SensorEntity):
    """Gesommeerde verwachte productie vandaag over alle PV-strings — dit is
    ook de sensor die energy.py als Energiedashboard-forecast-bron gebruikt."""
    _attr_has_entity_name = True
    _attr_name = "Geschatte energieproductie - vandaag"
    _attr_icon = "mdi:solar-power"
    _attr_device_class = SensorDeviceClass.ENERGY
    _attr_state_class = SensorStateClass.TOTAL
    _attr_native_unit_of_measurement = UnitOfEnergy.KILO_WATT_HOUR

    def __init__(self, coordinator: PvForecastCoordinator, entry: ConfigEntry) -> None:
        super().__init__(coordinator)
        self._attr_unique_id = f"{entry.entry_id}_pv_total_today"
        self._attr_device_info = _pv_device_info(entry)

    @property
    def native_value(self):
        today = (self.coordinator.data or {}).get("today")
        return today["total"]["daily_total_kwh"] if today else None

    @property
    def extra_state_attributes(self) -> dict:
        today = (self.coordinator.data or {}).get("today")
        return {"quarters": today["total"]["quarters"]} if today else {}


class MijnThuisDataAgentPvTomorrowSensor(CoordinatorEntity[PvForecastCoordinator], SensorEntity):
    """Gesommeerde verwachte productie morgen over alle PV-strings."""
    _attr_has_entity_name = True
    _attr_name = "Geschatte energieproductie - morgen"
    _attr_icon = "mdi:solar-power"
    _attr_device_class = SensorDeviceClass.ENERGY
    _attr_state_class = SensorStateClass.TOTAL
    _attr_native_unit_of_measurement = UnitOfEnergy.KILO_WATT_HOUR

    def __init__(self, coordinator: PvForecastCoordinator, entry: ConfigEntry) -> None:
        super().__init__(coordinator)
        self._attr_unique_id = f"{entry.entry_id}_pv_total_tomorrow"
        self._attr_device_info = _pv_device_info(entry)

    @property
    def native_value(self):
        tomorrow = (self.coordinator.data or {}).get("tomorrow")
        return tomorrow["total"]["daily_total_kwh"] if tomorrow else None

    @property
    def extra_state_attributes(self) -> dict:
        tomorrow = (self.coordinator.data or {}).get("tomorrow")
        return {"quarters": tomorrow["total"]["quarters"]} if tomorrow else {}


class MijnThuisDataAgentPvNowSensor(CoordinatorEntity[PvForecastCoordinator], SensorEntity):
    """Geschat vermogen op dit moment (W) — afgeleid van het huidige kwartier."""
    _attr_has_entity_name = True
    _attr_name = "Geschatte energieproductie - nu"
    _attr_icon = "mdi:solar-power"
    _attr_device_class = SensorDeviceClass.POWER
    _attr_state_class = SensorStateClass.MEASUREMENT
    _attr_native_unit_of_measurement = UnitOfPower.WATT

    def __init__(self, coordinator: PvForecastCoordinator, entry: ConfigEntry) -> None:
        super().__init__(coordinator)
        self._attr_unique_id = f"{entry.entry_id}_pv_now"
        self._attr_device_info = _pv_device_info(entry)

    @property
    def native_value(self):
        today = (self.coordinator.data or {}).get("today")
        if not today:
            return None
        idx_map = index_by_quarter(today["total"]["quarters"])
        return round(get_current_production(idx_map, dt_util.now()) * 4 * 1000)


class MijnThuisDataAgentPvThisHourSensor(CoordinatorEntity[PvForecastCoordinator], SensorEntity):
    _attr_has_entity_name = True
    _attr_name = "Geschatte energieproductie - dit uur"
    _attr_icon = "mdi:solar-power"
    _attr_device_class = SensorDeviceClass.ENERGY
    _attr_state_class = SensorStateClass.TOTAL
    _attr_native_unit_of_measurement = UnitOfEnergy.KILO_WATT_HOUR

    def __init__(self, coordinator: PvForecastCoordinator, entry: ConfigEntry) -> None:
        super().__init__(coordinator)
        self._attr_unique_id = f"{entry.entry_id}_pv_this_hour"
        self._attr_device_info = _pv_device_info(entry)

    @property
    def native_value(self):
        today = (self.coordinator.data or {}).get("today")
        if not today:
            return None
        idx_map = index_by_quarter(today["total"]["quarters"])
        return get_current_hour_production(idx_map, dt_util.now())


class MijnThuisDataAgentPvNextHourSensor(CoordinatorEntity[PvForecastCoordinator], SensorEntity):
    _attr_has_entity_name = True
    _attr_name = "Geschatte energieproductie - volgend uur"
    _attr_icon = "mdi:solar-power"
    _attr_device_class = SensorDeviceClass.ENERGY
    _attr_state_class = SensorStateClass.TOTAL
    _attr_native_unit_of_measurement = UnitOfEnergy.KILO_WATT_HOUR

    def __init__(self, coordinator: PvForecastCoordinator, entry: ConfigEntry) -> None:
        super().__init__(coordinator)
        self._attr_unique_id = f"{entry.entry_id}_pv_next_hour"
        self._attr_device_info = _pv_device_info(entry)

    @property
    def native_value(self):
        today = (self.coordinator.data or {}).get("today")
        if not today:
            return None
        idx_map = index_by_quarter(today["total"]["quarters"])
        return get_next_hour_production(idx_map, dt_util.now())


class MijnThuisDataAgentPvRemainingTodaySensor(CoordinatorEntity[PvForecastCoordinator], SensorEntity):
    _attr_has_entity_name = True
    _attr_name = "Geschatte energieproductie - resterend vandaag"
    _attr_icon = "mdi:solar-power"
    _attr_device_class = SensorDeviceClass.ENERGY
    _attr_state_class = SensorStateClass.TOTAL
    _attr_native_unit_of_measurement = UnitOfEnergy.KILO_WATT_HOUR

    def __init__(self, coordinator: PvForecastCoordinator, entry: ConfigEntry) -> None:
        super().__init__(coordinator)
        self._attr_unique_id = f"{entry.entry_id}_pv_remaining_today"
        self._attr_device_info = _pv_device_info(entry)

    @property
    def native_value(self):
        today = (self.coordinator.data or {}).get("today")
        if not today:
            return None
        idx_map = index_by_quarter(today["total"]["quarters"])
        return get_remaining_production(idx_map, dt_util.now())


class MijnThuisDataAgentPvPeakTimeTodaySensor(CoordinatorEntity[PvForecastCoordinator], SensorEntity):
    _attr_has_entity_name = True
    _attr_name = "Tijdstip hoogste vermogenspiek - vandaag"
    _attr_icon = "mdi:clock-outline"
    _attr_device_class = SensorDeviceClass.TIMESTAMP

    def __init__(self, coordinator: PvForecastCoordinator, entry: ConfigEntry) -> None:
        super().__init__(coordinator)
        self._attr_unique_id = f"{entry.entry_id}_pv_peak_time_today"
        self._attr_device_info = _pv_device_info(entry)

    @property
    def native_value(self):
        today = (self.coordinator.data or {}).get("today")
        if not today:
            return None
        return peak_quarter_ts(today["total"]["quarters"])


class MijnThuisDataAgentPvPeakTimeTomorrowSensor(CoordinatorEntity[PvForecastCoordinator], SensorEntity):
    _attr_has_entity_name = True
    _attr_name = "Tijdstip hoogste vermogenspiek - morgen"
    _attr_icon = "mdi:clock-outline"
    _attr_device_class = SensorDeviceClass.TIMESTAMP

    def __init__(self, coordinator: PvForecastCoordinator, entry: ConfigEntry) -> None:
        super().__init__(coordinator)
        self._attr_unique_id = f"{entry.entry_id}_pv_peak_time_tomorrow"
        self._attr_device_info = _pv_device_info(entry)

    @property
    def native_value(self):
        tomorrow = (self.coordinator.data or {}).get("tomorrow")
        if not tomorrow:
            return None
        return peak_quarter_ts(tomorrow["total"]["quarters"])


class MijnThuisDataAgentPvStringSensor(CoordinatorEntity[PvForecastCoordinator], SensorEntity):
    """Verwachte productie vandaag voor één specifieke PV-string, zodat de
    gebruiker per dak/string kan kiezen wat hij in HA gebruikt."""
    _attr_has_entity_name = True
    _attr_icon = "mdi:solar-power"
    _attr_device_class = SensorDeviceClass.ENERGY
    _attr_state_class = SensorStateClass.TOTAL
    _attr_native_unit_of_measurement = UnitOfEnergy.KILO_WATT_HOUR

    def __init__(self, coordinator: PvForecastCoordinator, entry: ConfigEntry, string_id: str, name: str) -> None:
        super().__init__(coordinator)
        self._string_id = string_id
        self._attr_unique_id = f"{entry.entry_id}_pv_{string_id}_today"
        self._attr_name = f"Geschatte energieproductie - vandaag ({name})"
        self._attr_device_info = _pv_device_info(entry)

    @property
    def _string_data(self) -> dict | None:
        today = (self.coordinator.data or {}).get("today")
        if not today:
            return None
        return today.get("pv_strings", {}).get(self._string_id)

    @property
    def native_value(self):
        data = self._string_data
        if not data:
            return None
        return round(sum(q["production_kwh"] for q in data["quarters"]), 4)

    @property
    def extra_state_attributes(self) -> dict:
        data = self._string_data
        return {"quarters": data["quarters"]} if data else {}


# ---------------------------------------------------------------------------
# Prijs-sensoren (stroom + gas, kaal + all-in)
# ---------------------------------------------------------------------------

def _price_device_info(entry: ConfigEntry, commodity: str) -> DeviceInfo:
    names = {"electricity": "MijnThuisData Agent - Energieprijzen", "gas": "MijnThuisData Agent - Gasprijzen"}
    return DeviceInfo(
        identifiers={(DOMAIN, f"{entry.entry_id}_price_{commodity}")},
        name=names[commodity],
        manufacturer="MijnThuisData",
    )


def _today_and_tomorrow(commodity_data: dict | None) -> tuple[dict | None, dict | None]:
    today = dt_util.now().date()
    return day_by_date(commodity_data, today.isoformat()), day_by_date(commodity_data, (today + timedelta(days=1)).isoformat())


def _compute_current(commodity_data, field, interval_minutes):
    today, _ = _today_and_tomorrow(commodity_data)
    return current_price(today["prices"], field) if today else None


def _compute_previous(commodity_data, field, interval_minutes):
    today, _ = _today_and_tomorrow(commodity_data)
    return previous_price(today["prices"], field, interval_minutes) if today else None


def _compute_next(commodity_data, field, interval_minutes):
    today, _ = _today_and_tomorrow(commodity_data)
    return next_price(today["prices"], field, interval_minutes) if today else None


def _compute_average(commodity_data, field, interval_minutes):
    today, _ = _today_and_tomorrow(commodity_data)
    return day_stats(today["prices"], field)["average"] if today else None


def _compute_lowest(commodity_data, field, interval_minutes):
    today, _ = _today_and_tomorrow(commodity_data)
    return day_stats(today["prices"], field)["lowest"] if today else None


def _compute_lowest_ts(commodity_data, field, interval_minutes):
    today, _ = _today_and_tomorrow(commodity_data)
    ts = day_stats(today["prices"], field)["lowest_ts"] if today else None
    return dt_util.parse_datetime(ts) if ts else None


def _compute_highest(commodity_data, field, interval_minutes):
    today, _ = _today_and_tomorrow(commodity_data)
    return day_stats(today["prices"], field)["highest"] if today else None


def _compute_highest_ts(commodity_data, field, interval_minutes):
    today, _ = _today_and_tomorrow(commodity_data)
    ts = day_stats(today["prices"], field)["highest_ts"] if today else None
    return dt_util.parse_datetime(ts) if ts else None


def _compute_pct_of_max(commodity_data, field, interval_minutes):
    today, _ = _today_and_tomorrow(commodity_data)
    if not today:
        return None
    cur = current_price(today["prices"], field)
    highest = day_stats(today["prices"], field)["highest"]
    return pct_of_max(cur, highest)


def _compute_intervals_leq(commodity_data, field, interval_minutes):
    today, _ = _today_and_tomorrow(commodity_data)
    if not today:
        return None
    cur = current_price(today["prices"], field)
    return intervals_priced_equal_or_lower(today["prices"], field, cur)


def _compute_tomorrow_average(commodity_data, field, interval_minutes):
    _, tomorrow = _today_and_tomorrow(commodity_data)
    return day_stats(tomorrow["prices"], field)["average"] if tomorrow else None


def _compute_tomorrow_lowest(commodity_data, field, interval_minutes):
    _, tomorrow = _today_and_tomorrow(commodity_data)
    return day_stats(tomorrow["prices"], field)["lowest"] if tomorrow else None


def _compute_tomorrow_lowest_ts(commodity_data, field, interval_minutes):
    _, tomorrow = _today_and_tomorrow(commodity_data)
    ts = day_stats(tomorrow["prices"], field)["lowest_ts"] if tomorrow else None
    return dt_util.parse_datetime(ts) if ts else None


def _compute_tomorrow_highest(commodity_data, field, interval_minutes):
    _, tomorrow = _today_and_tomorrow(commodity_data)
    return day_stats(tomorrow["prices"], field)["highest"] if tomorrow else None


def _compute_tomorrow_highest_ts(commodity_data, field, interval_minutes):
    _, tomorrow = _today_and_tomorrow(commodity_data)
    ts = day_stats(tomorrow["prices"], field)["highest_ts"] if tomorrow else None
    return dt_util.parse_datetime(ts) if ts else None


def _compute_upcoming_lowest(commodity_data, field, interval_minutes):
    today, tomorrow = _today_and_tomorrow(commodity_data)
    return day_stats(future_points(today, tomorrow), field)["lowest"]


def _compute_upcoming_lowest_ts(commodity_data, field, interval_minutes):
    today, tomorrow = _today_and_tomorrow(commodity_data)
    ts = day_stats(future_points(today, tomorrow), field)["lowest_ts"]
    return dt_util.parse_datetime(ts) if ts else None


def _compute_upcoming_highest(commodity_data, field, interval_minutes):
    today, tomorrow = _today_and_tomorrow(commodity_data)
    return day_stats(future_points(today, tomorrow), field)["highest"]


def _compute_upcoming_highest_ts(commodity_data, field, interval_minutes):
    today, tomorrow = _today_and_tomorrow(commodity_data)
    ts = day_stats(future_points(today, tomorrow), field)["highest_ts"]
    return dt_util.parse_datetime(ts) if ts else None


# (metric_key, naam, eenheid, device_class, state_class, icoon, compute_fn)
_ELECTRICITY_METRICS = [
    ("current_hour", "Huidig uur", "€/kWh", None, SensorStateClass.MEASUREMENT, "mdi:currency-eur", _compute_current),
    ("previous_hour", "Vorig uur", "€/kWh", None, None, "mdi:currency-eur", _compute_previous),
    ("next_hour", "Volgend uur", "€/kWh", None, None, "mdi:currency-eur", _compute_next),
    ("average_today", "Gemiddelde prijs vandaag", "€/kWh", None, None, "mdi:chart-bell-curve", _compute_average),
    ("lowest_today", "Laagste prijs vandaag", "€/kWh", None, None, "mdi:trending-down", _compute_lowest),
    ("lowest_today_time", "Tijdstip laagste prijs vandaag", None, SensorDeviceClass.TIMESTAMP, None, "mdi:clock-outline", _compute_lowest_ts),
    ("highest_today", "Hoogste prijs vandaag", "€/kWh", None, None, "mdi:trending-up", _compute_highest),
    ("highest_today_time", "Tijdstip hoogste prijs vandaag", None, SensorDeviceClass.TIMESTAMP, None, "mdi:clock-outline", _compute_highest_ts),
    ("pct_of_max", "Percentage van hoogste prijs vandaag", "%", None, None, "mdi:percent", _compute_pct_of_max),
    ("intervals_leq", "Kwartieren geprijsd op of onder huidig niveau", "kwartieren", None, None, "mdi:sort-clock-ascending-outline", _compute_intervals_leq),
    ("average_tomorrow", "Gemiddelde prijs morgen", "€/kWh", None, None, "mdi:chart-bell-curve", _compute_tomorrow_average),
    ("lowest_tomorrow", "Laagste prijs morgen", "€/kWh", None, None, "mdi:trending-down", _compute_tomorrow_lowest),
    ("lowest_tomorrow_time", "Tijdstip laagste prijs morgen", None, SensorDeviceClass.TIMESTAMP, None, "mdi:clock-outline", _compute_tomorrow_lowest_ts),
    ("highest_tomorrow", "Hoogste prijs morgen", "€/kWh", None, None, "mdi:trending-up", _compute_tomorrow_highest),
    ("highest_tomorrow_time", "Tijdstip hoogste prijs morgen", None, SensorDeviceClass.TIMESTAMP, None, "mdi:clock-outline", _compute_tomorrow_highest_ts),
    ("upcoming_lowest", "Eerstvolgende laagste prijs", "€/kWh", None, None, "mdi:trending-down", _compute_upcoming_lowest),
    ("upcoming_lowest_time", "Tijdstip eerstvolgende laagste prijs", None, SensorDeviceClass.TIMESTAMP, None, "mdi:clock-outline", _compute_upcoming_lowest_ts),
    ("upcoming_highest", "Eerstvolgende hoogste prijs", "€/kWh", None, None, "mdi:trending-up", _compute_upcoming_highest),
    ("upcoming_highest_time", "Tijdstip eerstvolgende hoogste prijs", None, SensorDeviceClass.TIMESTAMP, None, "mdi:clock-outline", _compute_upcoming_highest_ts),
]
_GAS_METRICS = [
    ("current_hour", "Huidig uur", "€/m³", None, SensorStateClass.MEASUREMENT, "mdi:currency-eur", _compute_current),
    ("previous_hour", "Vorig uur", "€/m³", None, None, "mdi:currency-eur", _compute_previous),
    ("next_hour", "Volgend uur", "€/m³", None, None, "mdi:currency-eur", _compute_next),
    ("average_tomorrow", "Gemiddelde prijs morgen", "€/m³", None, None, "mdi:chart-bell-curve", _compute_tomorrow_average),
    ("lowest_tomorrow", "Laagste prijs morgen", "€/m³", None, None, "mdi:trending-down", _compute_tomorrow_lowest),
    ("highest_tomorrow", "Hoogste prijs morgen", "€/m³", None, None, "mdi:trending-up", _compute_tomorrow_highest),
]

# (commodity, interval_minutes, {variant: field}) — het veld wisselt live mee
# met coordinator.variant (zie switch.py), geen losse sensoren per variant.
_PRICE_COMMODITIES = [
    ("electricity", 15, {"market": "purchase_market_price", "all_in": "purchase_all_in_price"}, _ELECTRICITY_METRICS),
    ("gas", 60, {"market": "market_price", "all_in": "all_in_price"}, _GAS_METRICS),
]


class MijnThuisDataAgentPriceSensor(CoordinatorEntity[PriceCoordinator], SensorEntity):
    """Eén sensor per (commodity, metric) — welk prijsveld (marktprijs/all-in)
    getoond wordt bepaalt de switch-entiteit (switch.py::coordinator.variant),
    dus geen dubbele sensoren per variant."""
    _attr_has_entity_name = True

    def __init__(
        self, coordinator: PriceCoordinator, entry: ConfigEntry, commodity: str,
        field_by_variant: dict[str, str], interval_minutes: int, metric_key: str, name: str,
        unit: str | None, device_class: SensorDeviceClass | None, state_class: SensorStateClass | None,
        icon: str, compute_fn,
    ) -> None:
        super().__init__(coordinator)
        self._field_by_variant = field_by_variant
        self._interval_minutes = interval_minutes
        self._compute_fn = compute_fn
        self._commodity_key = commodity
        # Alleen de "huidig uur"-sensor draagt de volledige dagreeks als attribuut
        # (voor grafiekkaarten, bv. ApexCharts-card) — niet elke sensor, dat zou
        # dezelfde lijst tientallen keren dupliceren.
        self._include_price_list = metric_key == "current_hour"
        self._attr_unique_id = f"{entry.entry_id}_price_{commodity}_{metric_key}"
        self._attr_name = name
        self._attr_native_unit_of_measurement = unit
        self._attr_device_class = device_class
        self._attr_state_class = state_class
        self._attr_icon = icon
        self._attr_device_info = _price_device_info(entry, commodity)

    @property
    def _field(self) -> str:
        return self._field_by_variant[self.coordinator.variant]

    @property
    def _commodity_data(self) -> dict | None:
        return (self.coordinator.data or {}).get(self._commodity_key)

    @property
    def native_value(self):
        return self._compute_fn(self._commodity_data, self._field, self._interval_minutes)

    @property
    def extra_state_attributes(self) -> dict:
        if not self._include_price_list:
            return {}
        today, tomorrow = _today_and_tomorrow(self._commodity_data)
        field = self._field
        return {
            "prices_today": [{"ts": p["ts"], "price": p.get(field)} for p in (today or {}).get("prices", [])],
            "prices_tomorrow": [{"ts": p["ts"], "price": p.get(field)} for p in (tomorrow or {}).get("prices", [])],
        }


def _build_price_entities(coordinator: PriceCoordinator, entry: ConfigEntry) -> list[MijnThuisDataAgentPriceSensor]:
    entities = []
    for commodity, interval_minutes, field_by_variant, metrics in _PRICE_COMMODITIES:
        for metric_key, name, unit, device_class, state_class, icon, compute_fn in metrics:
            entities.append(MijnThuisDataAgentPriceSensor(
                coordinator, entry, commodity, field_by_variant, interval_minutes, metric_key, name,
                unit, device_class, state_class, icon, compute_fn,
            ))
    return entities
