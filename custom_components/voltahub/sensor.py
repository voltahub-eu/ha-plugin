"""One sensor entity per metric per sub-integration. device_class/
state_class/unit are derived from the metric name via a small
mapping table for known HomeWizard fields — the Voltahub agent itself doesn't
need this (it doesn't know about HA device classes), but it's needed here to
make the agent useful locally in HA as well, not just as a forwarder to the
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
from .coordinator import VoltahubAgentPollCoordinator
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
from .ws_client import VoltahubAgentWsClient
from homeassistant.util import dt as dt_util

# (metric-suffix, device_class, state_class, unit) — first match wins.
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


def _instance_device_info(coordinator: VoltahubAgentPollCoordinator) -> DeviceInfo:
    """Shared HA device per sub-integration instance (identifiers on
    customer_integration_id) — all sensors of the same link (metric
    sensors, status sensor, queue/count/last-reading) are grouped this way
    under a single device, regardless of source mode.

    Manufacturer is deliberately always "Voltahub", never the underlying
    hardware brand (HomeWizard, Enphase, ...) — this integration is a
    Voltahub product, and showing a third-party brand name here could be
    read as claiming an affiliation with that manufacturer that doesn't
    exist."""
    device_name = coordinator.integration_name
    if coordinator.instance_label and coordinator.instance_label != device_name:
        device_name = f"{device_name} ({coordinator.instance_label})"
    return DeviceInfo(
        identifiers={(DOMAIN, coordinator.customer_integration_id)},
        name=device_name,
        manufacturer="Voltahub",
    )


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry, async_add_entities: AddEntitiesCallback) -> None:
    entry_data = hass.data[DOMAIN][entry.entry_id]
    entities: list[VoltahubAgentSensor] = []
    known_metrics: dict[str, set[str]] = {}

    for coord in entry_data["coordinators"].values():
        # ha_entity mode reuses an already-existing HA entity (e.g. HA's
        # official Enphase Envoy integration) — a separate copy sensor per
        # metric would be pure duplication: the source is already
        # visible/usable in HA itself, and the flow to the platform already
        # runs via discovery.py's subscription, not via these entities. We
        # do still create a device + a single status sensor (see
        # VoltahubAgentHaEntityStatusSensor) — without that there'd be
        # no way to see in HA itself which links are active and which source
        # entities they actually follow.
        if coord.source_mode == SOURCE_MODE_HA_ENTITY:
            entities.append(VoltahubAgentHaEntityStatusSensor(coord))
        else:
            metrics = list((coord.data or {}).keys())
            known_metrics[coord.customer_integration_id] = set(metrics)
            for metric in metrics:
                entities.append(VoltahubAgentSensor(coord, metric))
        # The following apply to both source modes — provide per-instance
        # insight without having to go to the platform.
        entities.append(VoltahubAgentModeSensor(coord))
        entities.append(VoltahubAgentInstanceQueueSensor(coord, entry_data["queue"]))
        entities.append(VoltahubAgentMeterCountSensor(coord))
        entities.append(VoltahubAgentLastReadingSensor(coord))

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
                new_entities.append(VoltahubAgentSensor(coord, metric))
        if new_entities:
            async_add_entities(new_entities)

    for coord in entry_data["coordinators"].values():
        coord.async_add_listener(_add_new_metrics)

    # Agent-wide status sensors (separate from sub-integrations) — provide
    # insight into the health of the link itself without having to go to
    # the platform (see plan: async-strolling-island.md, Phase 1).
    async_add_entities([
        VoltahubAgentLastSyncSensor(entry, entry_data["ws_client"]),
        VoltahubAgentQueueSensor(entry, entry_data["queue"]),
        VoltahubAgentLastErrorSensor(entry, entry_data["ws_client"]),
    ])

    # PV forecast: total sensor (also the source for
    # energy.py::async_get_solar_forecast) + a dedicated sensor per PV string.
    # Strings can be added/removed on the platform side at any time, so new
    # string ids are still added via the coordinator listener (same pattern
    # as _add_new_metrics above for sub-integration metrics).
    # Can be turned off by the customer via the platform
    # (devices.pv_forecast_sensors_enabled, see _apply_config_impl in
    # __init__.py) — then these sensors aren't even added here.
    if entry_data.get("pv_forecast_enabled", True):
        pv_coordinator: PvForecastCoordinator = entry_data["pv_forecast_coordinator"]
        known_pv_strings: set[str] = set()

        def _pv_entities_for_new_strings() -> list[VoltahubAgentPvStringSensor]:
            new_entities = []
            for string_id, name in _known_pv_strings(pv_coordinator).items():
                if string_id in known_pv_strings:
                    continue
                known_pv_strings.add(string_id)
                new_entities.append(VoltahubAgentPvStringSensor(pv_coordinator, entry, string_id, name))
            return new_entities

        async_add_entities([
            VoltahubAgentPvTotalSensor(pv_coordinator, entry),
            VoltahubAgentPvNowSensor(pv_coordinator, entry),
            VoltahubAgentPvThisHourSensor(pv_coordinator, entry),
            VoltahubAgentPvNextHourSensor(pv_coordinator, entry),
            VoltahubAgentPvRemainingTodaySensor(pv_coordinator, entry),
            VoltahubAgentPvTomorrowSensor(pv_coordinator, entry),
            VoltahubAgentPvPeakTimeTodaySensor(pv_coordinator, entry),
            VoltahubAgentPvPeakTimeTomorrowSensor(pv_coordinator, entry),
        ])
        async_add_entities(_pv_entities_for_new_strings())

        @callback
        def _add_new_pv_strings() -> None:
            new_entities = _pv_entities_for_new_strings()
            if new_entities:
                async_add_entities(new_entities)

        pv_coordinator.async_add_listener(_add_new_pv_strings)

    # Dynamic electricity/gas prices — two "devices" (Electricity prices/Gas prices).
    # Can be turned off via devices.price_sensors_enabled, same mechanism as above.
    if entry_data.get("price_sensors_enabled", True):
        price_coordinator: PriceCoordinator = entry_data["price_coordinator"]
        async_add_entities(_build_price_entities(price_coordinator, entry))


class VoltahubAgentSensor(CoordinatorEntity[VoltahubAgentPollCoordinator], SensorEntity):
    _attr_has_entity_name = True

    def __init__(self, coordinator: VoltahubAgentPollCoordinator, metric: str) -> None:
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


class VoltahubAgentHaEntityStatusSensor(CoordinatorEntity[VoltahubAgentPollCoordinator], SensorEntity):
    """A single summary sensor per ha_entity link — shows whether the
    link is active and which source entities are actually being followed,
    without creating a separate copy entity for every followed metric
    (see async_setup_entry above). This still gives insight in HA itself
    into which sub-integrations are active, which used to be obvious
    automatically before the copy sensors were removed."""
    _attr_has_entity_name = True
    _attr_name = "Status"
    _attr_icon = "mdi:link-variant"

    def __init__(self, coordinator: VoltahubAgentPollCoordinator) -> None:
        super().__init__(coordinator)
        self._attr_unique_id = f"{coordinator.customer_integration_id}_status"
        self._attr_device_info = _instance_device_info(coordinator)

    @property
    def native_value(self) -> str:
        return "active" if self.coordinator.subscribed_entity_ids else "no entities found"

    @property
    def extra_state_attributes(self) -> dict:
        entity_ids = sorted(self.coordinator.subscribed_entity_ids)
        return {
            "followed_entities": entity_ids,
            "count": len(entity_ids),
            # Progress/result of the "Sync history" button
            # (button.py::VoltahubAgentHistorySyncButton) — None as
            # long as it has never been pressed.
            "history_sync": self.coordinator.backfill_status,
        }


class VoltahubAgentModeSensor(CoordinatorEntity[VoltahubAgentPollCoordinator], SensorEntity):
    """Shows per instance how the reading comes in — polled directly
    (agent queries the device itself) or taken over from an already-existing
    HA integration (ha_entity). Separate from the "Status" sensor (which only
    exists for ha_entity) so this is visible for every link, including
    device_poll — this makes clear right away in HA itself which behavior
    (and which buttons, such as history sync) applies."""
    _attr_has_entity_name = True
    _attr_name = "Reading method"
    _attr_icon = "mdi:swap-horizontal"
    _attr_device_class = SensorDeviceClass.ENUM
    _attr_options = ["polling", "source_plugin"]

    def __init__(self, coordinator: VoltahubAgentPollCoordinator) -> None:
        super().__init__(coordinator)
        self._attr_unique_id = f"{coordinator.customer_integration_id}_mode"
        self._attr_device_info = _instance_device_info(coordinator)

    @property
    def native_value(self) -> str:
        return "source_plugin" if self.coordinator.source_mode == SOURCE_MODE_HA_ENTITY else "polling"

    @property
    def extra_state_attributes(self) -> dict:
        if self.coordinator.source_mode == SOURCE_MODE_HA_ENTITY:
            description = "Taken over from an already-existing Home Assistant integration (no direct querying of the device)."
        else:
            description = "The agent queries the device directly itself, at the configured interval."
        return {"description": description}


class VoltahubAgentInstanceQueueSensor(SensorEntity):
    """Number of readings from this instance not yet sent to the
    platform — same idea as the agent-wide "Queue" sensor
    (VoltahubAgentQueueSensor), but filtered per integration_id instead
    of the entire local queue at once. Note: the queue only stores
    integration_id, not customer_integration_id — with two instances of
    the same integration on one device (e.g. two HomeWizard Water Meters)
    this therefore counts the queue of both combined, not per instance
    separately."""
    _attr_has_entity_name = True
    _attr_name = "Queue"
    _attr_state_class = SensorStateClass.MEASUREMENT
    _attr_native_unit_of_measurement = "readings"
    _attr_should_poll = True
    _attr_entity_category = EntityCategory.DIAGNOSTIC

    def __init__(self, coordinator: VoltahubAgentPollCoordinator, queue: ReadingQueue) -> None:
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


class VoltahubAgentMeterCountSensor(CoordinatorEntity[VoltahubAgentPollCoordinator], SensorEntity):
    """Number of meters/entities this instance currently reads — for
    ha_entity the number of subscribed source entities, for device_poll the
    number of fields the last poll produced."""
    _attr_has_entity_name = True
    _attr_name = "Meter count"
    _attr_state_class = SensorStateClass.MEASUREMENT
    _attr_native_unit_of_measurement = "meters"
    _attr_entity_category = EntityCategory.DIAGNOSTIC

    def __init__(self, coordinator: VoltahubAgentPollCoordinator) -> None:
        super().__init__(coordinator)
        self._attr_unique_id = f"{coordinator.customer_integration_id}_meter_count"
        self._attr_device_info = _instance_device_info(coordinator)

    @property
    def native_value(self) -> int:
        if self.coordinator.source_mode == SOURCE_MODE_HA_ENTITY:
            return len(self.coordinator.subscribed_entity_ids)
        return len(self.coordinator.data or {})


class VoltahubAgentLastReadingSensor(CoordinatorEntity[VoltahubAgentPollCoordinator], SensorEntity):
    """Timestamp of the last reading received for this instance — for
    ha_entity this is the moment one of the followed source entities last
    actually changed (coordinator.last_reading_at is updated on every
    ingest_readings() call, see coordinator.py)."""
    _attr_has_entity_name = True
    _attr_name = "Last reading"
    _attr_device_class = SensorDeviceClass.TIMESTAMP
    _attr_entity_category = EntityCategory.DIAGNOSTIC

    def __init__(self, coordinator: VoltahubAgentPollCoordinator) -> None:
        super().__init__(coordinator)
        self._attr_unique_id = f"{coordinator.customer_integration_id}_last_reading"
        self._attr_device_info = _instance_device_info(coordinator)

    @property
    def native_value(self):
        return self.coordinator.last_reading_at


class VoltahubAgentLastSyncSensor(SensorEntity):
    """Timestamp of the last successful transmission to the platform —
    unexpectedly long ago is an early signal that something is wrong,
    without having to check the platform for it."""
    _attr_has_entity_name = True
    _attr_name = "Last sync"
    _attr_device_class = SensorDeviceClass.TIMESTAMP
    _attr_should_poll = True

    def __init__(self, entry: ConfigEntry, ws_client: VoltahubAgentWsClient) -> None:
        self._ws_client = ws_client
        self._attr_unique_id = f"{entry.entry_id}_last_sync"
        self._attr_device_info = agent_device_info(entry)

    @property
    def native_value(self):
        return self._ws_client.last_sync_at


class VoltahubAgentQueueSensor(SensorEntity):
    """Number of readings not yet sent to the platform — if this
    unexpectedly climbs (instead of hovering around 0), sending is no longer
    succeeding (WS down, platform unreachable) while measurements are still
    being taken locally as normal."""
    _attr_has_entity_name = True
    _attr_name = "Queue"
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


class VoltahubAgentLastErrorSensor(SensorEntity):
    """Last known authentication/connection error — empty as long as
    everything is fine. A separate sensor instead of just an attribute, so
    it's easy to use in a dashboard/automation."""
    _attr_has_entity_name = True
    _attr_name = "Last error"
    _attr_should_poll = True

    def __init__(self, entry: ConfigEntry, ws_client: VoltahubAgentWsClient) -> None:
        self._ws_client = ws_client
        self._attr_unique_id = f"{entry.entry_id}_last_error"
        self._attr_device_info = agent_device_info(entry)

    @property
    def native_value(self):
        return self._ws_client.auth_error or "None"


def _known_pv_strings(coordinator: PvForecastCoordinator) -> dict[str, str]:
    """string_id -> name, from the most recent 'today' forecast (used to
    know which per-string sensors should exist)."""
    today = (coordinator.data or {}).get("today")
    if not today:
        return {}
    return {sid: s["name"] for sid, s in today.get("pv_strings", {}).items()}


def _pv_device_info(entry: ConfigEntry) -> DeviceInfo:
    return DeviceInfo(
        identifiers={(DOMAIN, f"{entry.entry_id}_pv")},
        name="Voltahub - Solar Forecast",
        manufacturer="Voltahub",
    )


class VoltahubAgentPvTotalSensor(CoordinatorEntity[PvForecastCoordinator], SensorEntity):
    """Summed expected production today across all PV strings — this is
    also the sensor energy.py uses as the Energy Dashboard forecast source."""
    _attr_has_entity_name = True
    _attr_name = "Estimated energy production - today"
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


class VoltahubAgentPvTomorrowSensor(CoordinatorEntity[PvForecastCoordinator], SensorEntity):
    """Summed expected production tomorrow across all PV strings."""
    _attr_has_entity_name = True
    _attr_name = "Estimated energy production - tomorrow"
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


class VoltahubAgentPvNowSensor(CoordinatorEntity[PvForecastCoordinator], SensorEntity):
    """Estimated power right now (W) — derived from the current quarter-hour."""
    _attr_has_entity_name = True
    _attr_name = "Estimated energy production - now"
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


class VoltahubAgentPvThisHourSensor(CoordinatorEntity[PvForecastCoordinator], SensorEntity):
    _attr_has_entity_name = True
    _attr_name = "Estimated energy production - this hour"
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


class VoltahubAgentPvNextHourSensor(CoordinatorEntity[PvForecastCoordinator], SensorEntity):
    _attr_has_entity_name = True
    _attr_name = "Estimated energy production - next hour"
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


class VoltahubAgentPvRemainingTodaySensor(CoordinatorEntity[PvForecastCoordinator], SensorEntity):
    _attr_has_entity_name = True
    _attr_name = "Estimated energy production - remaining today"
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


class VoltahubAgentPvPeakTimeTodaySensor(CoordinatorEntity[PvForecastCoordinator], SensorEntity):
    _attr_has_entity_name = True
    _attr_name = "Peak power time - today"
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


class VoltahubAgentPvPeakTimeTomorrowSensor(CoordinatorEntity[PvForecastCoordinator], SensorEntity):
    _attr_has_entity_name = True
    _attr_name = "Peak power time - tomorrow"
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


class VoltahubAgentPvStringSensor(CoordinatorEntity[PvForecastCoordinator], SensorEntity):
    """Expected production today for one specific PV string, so the
    user can choose per roof/string what they use in HA."""
    _attr_has_entity_name = True
    _attr_icon = "mdi:solar-power"
    _attr_device_class = SensorDeviceClass.ENERGY
    _attr_state_class = SensorStateClass.TOTAL
    _attr_native_unit_of_measurement = UnitOfEnergy.KILO_WATT_HOUR

    def __init__(self, coordinator: PvForecastCoordinator, entry: ConfigEntry, string_id: str, name: str) -> None:
        super().__init__(coordinator)
        self._string_id = string_id
        self._attr_unique_id = f"{entry.entry_id}_pv_{string_id}_today"
        self._attr_name = f"Estimated energy production - today ({name})"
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
# Price sensors (electricity + gas, bare + all-in)
# ---------------------------------------------------------------------------

def _price_device_info(entry: ConfigEntry, commodity: str) -> DeviceInfo:
    names = {"electricity": "Voltahub - Electricity prices", "gas": "Voltahub - Gas prices"}
    return DeviceInfo(
        identifiers={(DOMAIN, f"{entry.entry_id}_price_{commodity}")},
        name=names[commodity],
        manufacturer="Voltahub",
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


# (metric_key, name, unit, device_class, state_class, icon, compute_fn)
_ELECTRICITY_METRICS = [
    ("current_hour", "Current hour", "€/kWh", None, SensorStateClass.MEASUREMENT, "mdi:currency-eur", _compute_current),
    ("previous_hour", "Previous hour", "€/kWh", None, None, "mdi:currency-eur", _compute_previous),
    ("next_hour", "Next hour", "€/kWh", None, None, "mdi:currency-eur", _compute_next),
    ("average_today", "Average price today", "€/kWh", None, None, "mdi:chart-bell-curve", _compute_average),
    ("lowest_today", "Lowest price today", "€/kWh", None, None, "mdi:trending-down", _compute_lowest),
    ("lowest_today_time", "Time of lowest price today", None, SensorDeviceClass.TIMESTAMP, None, "mdi:clock-outline", _compute_lowest_ts),
    ("highest_today", "Highest price today", "€/kWh", None, None, "mdi:trending-up", _compute_highest),
    ("highest_today_time", "Time of highest price today", None, SensorDeviceClass.TIMESTAMP, None, "mdi:clock-outline", _compute_highest_ts),
    ("pct_of_max", "Percentage of highest price today", "%", None, None, "mdi:percent", _compute_pct_of_max),
    ("intervals_leq", "Quarter-hours priced at or below current level", "quarter-hours", None, None, "mdi:sort-clock-ascending-outline", _compute_intervals_leq),
    ("average_tomorrow", "Average price tomorrow", "€/kWh", None, None, "mdi:chart-bell-curve", _compute_tomorrow_average),
    ("lowest_tomorrow", "Lowest price tomorrow", "€/kWh", None, None, "mdi:trending-down", _compute_tomorrow_lowest),
    ("lowest_tomorrow_time", "Time of lowest price tomorrow", None, SensorDeviceClass.TIMESTAMP, None, "mdi:clock-outline", _compute_tomorrow_lowest_ts),
    ("highest_tomorrow", "Highest price tomorrow", "€/kWh", None, None, "mdi:trending-up", _compute_tomorrow_highest),
    ("highest_tomorrow_time", "Time of highest price tomorrow", None, SensorDeviceClass.TIMESTAMP, None, "mdi:clock-outline", _compute_tomorrow_highest_ts),
    ("upcoming_lowest", "Next lowest price", "€/kWh", None, None, "mdi:trending-down", _compute_upcoming_lowest),
    ("upcoming_lowest_time", "Time of next lowest price", None, SensorDeviceClass.TIMESTAMP, None, "mdi:clock-outline", _compute_upcoming_lowest_ts),
    ("upcoming_highest", "Next highest price", "€/kWh", None, None, "mdi:trending-up", _compute_upcoming_highest),
    ("upcoming_highest_time", "Time of next highest price", None, SensorDeviceClass.TIMESTAMP, None, "mdi:clock-outline", _compute_upcoming_highest_ts),
]
_GAS_METRICS = [
    ("current_hour", "Current hour", "€/m³", None, SensorStateClass.MEASUREMENT, "mdi:currency-eur", _compute_current),
    ("previous_hour", "Previous hour", "€/m³", None, None, "mdi:currency-eur", _compute_previous),
    ("next_hour", "Next hour", "€/m³", None, None, "mdi:currency-eur", _compute_next),
    ("average_tomorrow", "Average price tomorrow", "€/m³", None, None, "mdi:chart-bell-curve", _compute_tomorrow_average),
    ("lowest_tomorrow", "Lowest price tomorrow", "€/m³", None, None, "mdi:trending-down", _compute_tomorrow_lowest),
    ("highest_tomorrow", "Highest price tomorrow", "€/m³", None, None, "mdi:trending-up", _compute_tomorrow_highest),
]

# (commodity, interval_minutes, {variant: field}) — the field switches live
# with coordinator.variant (see switch.py), no separate sensors per variant.
_PRICE_COMMODITIES = [
    ("electricity", 15, {"market": "purchase_market_price", "all_in": "purchase_all_in_price"}, _ELECTRICITY_METRICS),
    ("gas", 60, {"market": "market_price", "all_in": "all_in_price"}, _GAS_METRICS),
]


class VoltahubAgentPriceSensor(CoordinatorEntity[PriceCoordinator], SensorEntity):
    """One sensor per (commodity, metric) — which price field (market
    price/all-in) is shown is determined by the switch entity
    (switch.py::coordinator.variant), so no duplicate sensors per variant."""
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
        # Only the "current hour" sensor carries the full day series as an
        # attribute (for chart cards, e.g. the ApexCharts card) — not every
        # sensor, that would duplicate the same list dozens of times.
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


def _build_price_entities(coordinator: PriceCoordinator, entry: ConfigEntry) -> list[VoltahubAgentPriceSensor]:
    entities = []
    for commodity, interval_minutes, field_by_variant, metrics in _PRICE_COMMODITIES:
        for metric_key, name, unit, device_class, state_class, icon, compute_fn in metrics:
            entities.append(VoltahubAgentPriceSensor(
                coordinator, entry, commodity, field_by_variant, interval_minutes, metric_key, name,
                unit, device_class, state_class, icon, compute_fn,
            ))
    return entities
