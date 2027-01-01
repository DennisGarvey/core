"""Test the Tessie sensor platform."""

from copy import deepcopy
from datetime import UTC, datetime
from unittest.mock import AsyncMock

from freezegun.api import FrozenDateTimeFactory
import pytest
from pytest_homeassistant.common import (
    async_fire_time_changed,
    mock_restore_cache_with_extra_data,
)
from syrupy.assertion import SnapshotAssertion

from homeassistant.components.tessie.const import STREAM_DISCONNECT_GRACE_PERIOD
from homeassistant.components.tessie.coordinator import TESSIE_SYNC_INTERVAL
from homeassistant.components.tessie.helpers import charge_state_to_option
from homeassistant.const import STATE_UNKNOWN, Platform
from homeassistant.core import HomeAssistant, State
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.typing import StateType

from .common import (
    TEST_STATE_OF_ALL_VEHICLES,
    TEST_VEHICLE_STATE_ONLINE,
    assert_entities,
    set_stream_connected,
    setup_platform,
)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("Charging", "charging"),
        ("charging", "charging"),
        (True, "charging"),
        (False, "stopped"),
        ("Unexpected", None),
    ],
)
def test_charge_state_to_option(value: StateType, expected: str | None) -> None:
    """Test charge state conversion for enum sensor values."""
    assert charge_state_to_option(value) == expected


@pytest.mark.usefixtures("entity_registry_enabled_by_default")
async def test_sensors(
    hass: HomeAssistant,
    snapshot: SnapshotAssertion,
    entity_registry: er.EntityRegistry,
    freezer: FrozenDateTimeFactory,
) -> None:
    """Tests that the sensor entities are correct."""

    freezer.move_to("2024-01-01 00:00:00+00:00")

    entry = await setup_platform(hass, [Platform.SENSOR])

    assert_entities(hass, entry.entry_id, entity_registry, snapshot)


@pytest.mark.parametrize(
    ("minutes_to_arrival", "expected_arrival"),
    [
        pytest.param(59.5, "2024-01-01T00:59:12+00:00", id="jitter_held"),
        pytest.param(60.0, "2024-01-01T01:00:10+00:00", id="change_shown"),
    ],
)
async def test_time_to_arrival_ignores_variance(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    minutes_to_arrival: float,
    expected_arrival: str,
) -> None:
    """Test the time to arrival ignores small changes from polling jitter."""
    entity_id = "sensor.test_time_to_arrival"
    freezer.move_to("2024-01-01 00:00:00+00:00")
    await setup_platform(hass, [Platform.SENSOR])

    state = hass.states.get(entity_id)
    assert state is not None
    assert state.state == "2024-01-01T00:59:12+00:00"

    vehicle_state = deepcopy(TEST_VEHICLE_STATE_ONLINE)
    vehicle_state["drive_state"]["active_route_minutes_to_arrival"] = minutes_to_arrival
    mock_get_state.return_value = vehicle_state
    freezer.tick(TESSIE_SYNC_INTERVAL)
    async_fire_time_changed(hass)
    await hass.async_block_till_done()

    state = hass.states.get(entity_id)
    assert state is not None
    assert state.state == expected_arrival


@pytest.mark.parametrize(
    ("minutes_to_full_charge", "expected_time"),
    [
        pytest.param(30, "2024-01-01T00:30:10+00:00", id="drift_held"),
        pytest.param(33, "2024-01-01T00:30:10+00:00", id="small_change_held"),
        pytest.param(34, "2024-01-01T00:34:20+00:00", id="change_shown"),
        pytest.param(0, STATE_UNKNOWN, id="charge_finished"),
    ],
)
async def test_time_to_full_charge_ignores_variance(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    minutes_to_full_charge: int,
    expected_time: str,
) -> None:
    """Test the time to full charge ignores small changes between polls."""
    entity_id = "sensor.test_time_to_full_charge"
    freezer.move_to("2024-01-01 00:00:00+00:00")
    await setup_platform(hass, [Platform.SENSOR])

    # The setup data has no charge in progress, the first poll does.
    freezer.tick(TESSIE_SYNC_INTERVAL)
    async_fire_time_changed(hass)
    await hass.async_block_till_done()

    state = hass.states.get(entity_id)
    assert state is not None
    assert state.state == "2024-01-01T00:30:10+00:00"

    vehicle_state = deepcopy(TEST_VEHICLE_STATE_ONLINE)
    vehicle_state["charge_state"]["minutes_to_full_charge"] = minutes_to_full_charge
    mock_get_state.return_value = vehicle_state
    freezer.tick(TESSIE_SYNC_INTERVAL)
    async_fire_time_changed(hass)
    await hass.async_block_till_done()

    state = hass.states.get(entity_id)
    assert state is not None
    assert state.state == expected_time


async def test_time_to_full_charge_after_pause(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
) -> None:
    """Test the old time to full charge is not shown after a charging pause."""
    entity_id = "sensor.test_time_to_full_charge"
    freezer.move_to("2024-01-01 00:00:00+00:00")
    await setup_platform(hass, [Platform.SENSOR])

    for minutes_to_full_charge, expected_time in (
        (30, "2024-01-01T00:30:10+00:00"),
        (0, STATE_UNKNOWN),
        (31, "2024-01-01T00:31:30+00:00"),
    ):
        vehicle_state = deepcopy(TEST_VEHICLE_STATE_ONLINE)
        vehicle_state["charge_state"]["minutes_to_full_charge"] = minutes_to_full_charge
        mock_get_state.return_value = vehicle_state
        freezer.tick(TESSIE_SYNC_INTERVAL)
        async_fire_time_changed(hass)
        await hass.async_block_till_done()

        state = hass.states.get(entity_id)
        assert state is not None
        assert state.state == expected_time


@pytest.mark.usefixtures("entity_registry_enabled_by_default")
async def test_streaming_sensors(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_fleet_telemetry_config: AsyncMock,
) -> None:
    """Test vehicle sensors updated via Fleet Telemetry."""
    freezer.move_to("2024-01-01 00:00:00+00:00")
    mock_fleet_telemetry_config.return_value = {
        "synced": True,
        "config": {
            "fields": {
                "Soc": {"interval_seconds": 60},
                "DetailedChargeState": {"interval_seconds": 1},
                "Gear": {"interval_seconds": 1},
                "Odometer": {"interval_seconds": 30},
                "InsideTemp": {"interval_seconds": 60},
                "TimeToFullCharge": {"interval_seconds": 60},
                "DestinationName": {"interval_seconds": 1},
                "ACChargingPower": {"interval_seconds": 60},
                "DCChargingPower": {"interval_seconds": 60},
                "ChargeRateMilePerHour": {"interval_seconds": 60},
                "VehicleSpeed": {"interval_seconds": 30},
                "RouteTrafficMinutesDelay": {"interval_seconds": 60},
                "ExpectedEnergyPercentAtTripArrival": {"interval_seconds": 60},
                "MilesToArrival": {"interval_seconds": 60},
                "MinutesToArrival": {"interval_seconds": 60},
                "NominalFullPackEnergyKwh": {"interval_seconds": 60},
                "LifetimeEnergyChargedKwh": {"interval_seconds": 3600},
                "FastChargerType": {"interval_seconds": 1},
                "SelfDrivingMilesSinceReset": {"interval_seconds": 30},
            }
        },
    }

    entry = await setup_platform(hass, [Platform.SENSOR])
    vehicle = entry.runtime_data.vehicles[0]
    assert vehicle.stream_vehicle is not None

    vehicle.stream_vehicle.handle_message(
        {
            "data": [
                {"key": "Soc", "value": {"doubleValue": 87.4}},
                {
                    "key": "DetailedChargeState",
                    "value": {
                        "detailedChargeStateValue": "DetailedChargeStateCharging"
                    },
                },
                {"key": "Gear", "value": {"shiftStateValue": "ShiftStateD"}},
                {"key": "Odometer", "value": {"doubleValue": 12345.6}},
                {"key": "InsideTemp", "value": {"doubleValue": 21.5000001}},
                {"key": "TimeToFullCharge", "value": {"doubleValue": 1.5}},
                {"key": "DestinationName", "value": {"stringValue": "Supercharger"}},
                {"key": "ACChargingPower", "value": {"doubleValue": 7.3}},
                {"key": "DCChargingPower", "value": {"doubleValue": 0.0}},
                {"key": "ChargeRateMilePerHour", "value": {"doubleValue": 30.0}},
                {"key": "VehicleSpeed", "value": {"doubleValue": 25.0}},
                {"key": "RouteTrafficMinutesDelay", "value": {"doubleValue": 5.0}},
                {
                    "key": "ExpectedEnergyPercentAtTripArrival",
                    "value": {"intValue": 98},
                },
                {
                    "key": "MilesToArrival",
                    "value": {"doubleValue": 0.415593897880975},
                },
                {
                    "key": "MinutesToArrival",
                    "value": {"doubleValue": 1.5452785394730817},
                },
                {
                    "key": "NominalFullPackEnergyKwh",
                    "value": {"doubleValue": 71.249999},
                },
                {"key": "LifetimeEnergyChargedKwh", "value": {"doubleValue": 15200.5}},
                {
                    "key": "FastChargerType",
                    "value": {"fastChargerValue": "FastChargerSupercharger"},
                },
                {"key": "SelfDrivingMilesSinceReset", "value": {"doubleValue": 412.3}},
            ]
        }
    )
    await hass.async_block_till_done()

    assert hass.states.get("sensor.test_battery_level").state == "87"
    assert hass.states.get("sensor.test_charging").state == "charging"
    assert hass.states.get("sensor.test_shift_state").state == "d"
    assert float(hass.states.get("sensor.test_odometer").state) == pytest.approx(
        19868.317, abs=0.01
    )
    assert hass.states.get("sensor.test_inside_temperature").state == "21.5"
    assert (
        hass.states.get("sensor.test_time_to_full_charge").state
        == "2024-01-01T01:30:00+00:00"
    )
    assert hass.states.get("sensor.test_destination").state == "Supercharger"
    assert float(hass.states.get("sensor.test_speed").state) == pytest.approx(
        25 * 1.609344, abs=0.001
    )
    assert float(hass.states.get("sensor.test_distance_to_arrival").state) == (
        pytest.approx(0.42 * 1.609344, abs=0.001)
    )
    assert hass.states.get("sensor.test_state_of_charge_at_arrival").state == "98"
    assert (
        hass.states.get("sensor.test_time_to_arrival").state
        == "2024-01-01T00:01:33+00:00"
    )

    # Numeric stringValue payloads (older telemetry configs) are coerced cleanly
    vehicle.stream_vehicle.handle_message(
        {
            "data": [
                {"key": "TimeToFullCharge", "value": {"stringValue": "2.0"}},
            ]
        }
    )
    await hass.async_block_till_done()

    assert (
        hass.states.get("sensor.test_time_to_full_charge").state
        == "2024-01-01T02:00:00+00:00"
    )
    assert hass.states.get("sensor.test_charger_power").state == "7"
    assert hass.states.get("sensor.test_traffic_delay").state == "5"

    # DC charging power overrides AC when active
    vehicle.stream_vehicle.handle_message(
        {
            "data": [
                {"key": "ACChargingPower", "value": {"doubleValue": 0.0}},
                {"key": "DCChargingPower", "value": {"doubleValue": 145.5}},
            ]
        }
    )
    await hass.async_block_till_done()
    assert hass.states.get("sensor.test_charger_power").state == "146"
    assert hass.states.get("sensor.test_nominal_full_pack_energy").state == "71.25"
    assert hass.states.get("sensor.test_lifetime_energy_charged").state == "15200.5"
    assert hass.states.get("sensor.test_fast_charger_type").state == "Supercharger"
    assert float(hass.states.get("sensor.test_self_driving_distance").state) == (
        pytest.approx(412.3 * 1.609344, abs=0.01)
    )


@pytest.mark.parametrize(
    ("previous", "unit"), [(412.3, "mi"), (0, "mi"), (None, "mi"), (10, "km")]
)
async def test_restore_self_driving_distance(
    hass: HomeAssistant,
    mock_fleet_telemetry_config: AsyncMock,
    previous: float | None,
    unit: str,
) -> None:
    """Restore native miles until a live update, including a reset, replaces them."""
    entity_id = "sensor.test_self_driving_distance"
    signal = "SelfDrivingMilesSinceReset"
    if previous is not None:
        mock_restore_cache_with_extra_data(
            hass,
            [
                (
                    State(
                        entity_id,
                        str(previous * 1.609344),
                        {"unit_of_measurement": "km"},
                    ),
                    {"native_value": previous, "native_unit_of_measurement": unit},
                )
            ],
        )
    mock_fleet_telemetry_config.return_value = {
        "synced": True,
        "config": {"fields": {signal: {"interval_seconds": 30}}},
    }
    entry = await setup_platform(hass, [Platform.SENSOR])
    stream = entry.runtime_data.vehicles[0].stream_vehicle
    assert stream is not None
    set_stream_connected(stream, True)
    if previous is not None and unit == "mi":
        assert float(hass.states.get(entity_id).state) == pytest.approx(
            previous * 1.609344, abs=0.01
        )
    else:
        assert hass.states.get(entity_id).state == STATE_UNKNOWN
    stream.ingest({signal: 10})
    assert float(hass.states.get(entity_id).state) == pytest.approx(16.09, abs=0.01)
    stream.ingest({signal: 0})
    assert float(hass.states.get(entity_id).state) == 0
    stream.ingest({signal: None})
    assert hass.states.get(entity_id).state == STATE_UNKNOWN


@pytest.mark.usefixtures("entity_registry_enabled_by_default")
async def test_streaming_cumulative_totals_match_state_precision(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_fleet_telemetry_config: AsyncMock,
    mock_get_state: AsyncMock,
    mock_get_state_of_all_vehicles: AsyncMock,
) -> None:
    """Round streamed totals to /state precision across reconnect snapshots."""
    freezer.move_to("2024-01-01 00:00:00+00:00")
    snapshot = deepcopy(TEST_VEHICLE_STATE_ONLINE)
    snapshot["charge_state"]["lifetime_energy_used"] = 25625.385
    snapshot["charge_state"]["lifetime_energy_charged"] = 26642.435
    snapshot["vehicle_state"]["odometer"] = 57006.55196
    mock_get_state.return_value = snapshot
    vehicles = deepcopy(TEST_STATE_OF_ALL_VEHICLES)
    last_state = vehicles["results"][0]["last_state"]
    last_state["charge_state"]["lifetime_energy_used"] = 25625.385
    last_state["charge_state"]["lifetime_energy_charged"] = 26642.435
    last_state["vehicle_state"]["odometer"] = 57006.55196
    mock_get_state_of_all_vehicles.return_value = vehicles
    mock_fleet_telemetry_config.return_value = {
        "synced": True,
        "config": {
            "fields": {
                "LifetimeEnergyUsed": {"interval_seconds": 3600},
                "LifetimeEnergyChargedKwh": {"interval_seconds": 3600},
                "Odometer": {"interval_seconds": 30},
            }
        },
    }
    entry = await setup_platform(hass, [Platform.SENSOR])
    stream = entry.runtime_data.vehicles[0].stream_vehicle
    assert stream is not None
    set_stream_connected(stream, True)
    await hass.async_block_till_done(wait_background_tasks=True)
    timestamp = snapshot["charge_state"]["timestamp"]
    stream.handle_message(
        {
            "createdAt": datetime.fromtimestamp(timestamp / 1000 + 10, UTC).isoformat(),
            "data": [
                {
                    "key": "LifetimeEnergyUsed",
                    "value": {"doubleValue": 25625.3852171404},
                },
                {
                    "key": "LifetimeEnergyChargedKwh",
                    "value": {"doubleValue": 26642.4352654477},
                },
                {"key": "Odometer", "value": {"doubleValue": 57006.551960032}},
            ],
        }
    )
    await hass.async_block_till_done()
    assert hass.states.get("sensor.test_lifetime_energy_used").state == "25625.385"
    assert hass.states.get("sensor.test_lifetime_energy_charged").state == "26642.435"
    odometer_state = hass.states.get("sensor.test_odometer").state

    snapshot["charge_state"]["timestamp"] += 20000
    snapshot["vehicle_state"]["timestamp"] += 20000
    freezer.tick(TESSIE_SYNC_INTERVAL)
    async_fire_time_changed(hass)
    await hass.async_block_till_done(wait_background_tasks=True)
    assert hass.states.get("sensor.test_lifetime_energy_used").state == "25625.385"
    assert hass.states.get("sensor.test_lifetime_energy_charged").state == "26642.435"
    assert hass.states.get("sensor.test_odometer").state == odometer_state

    stream.handle_message(
        {
            "data": [
                {
                    "key": "LifetimeEnergyUsed",
                    "value": {"stringValue": "invalid"},
                }
            ]
        }
    )
    await hass.async_block_till_done()
    assert hass.states.get("sensor.test_lifetime_energy_used").state == STATE_UNKNOWN


@pytest.mark.parametrize(
    "gear", ["ShiftStateUnknown", "ShiftStateInvalid", "ShiftStateSNA"]
)
async def test_unknown_vehicle_enums(
    hass: HomeAssistant,
    mock_fleet_telemetry_config: AsyncMock,
    gear: str,
) -> None:
    """Unknown gear and charger readings must not leak protocol enum names."""
    mock_fleet_telemetry_config.return_value = {
        "synced": True,
        "config": {
            "fields": {
                "Gear": {"interval_seconds": 1},
                "FastChargerType": {"interval_seconds": 1},
            }
        },
    }
    entry = await setup_platform(hass, [Platform.SENSOR])
    stream = entry.runtime_data.vehicles[0].stream_vehicle
    assert stream is not None
    stream.handle_message(
        {
            "data": [
                {"key": "Gear", "value": {"shiftStateValue": gear}},
                {
                    "key": "FastChargerType",
                    "value": {"fastChargerValue": "FastChargerSNA"},
                },
            ]
        }
    )
    assert hass.states.get("sensor.test_shift_state").state == STATE_UNKNOWN
    assert hass.states.get("sensor.test_fast_charger_type").state == "<invalid>"


async def test_battery_level_recovery(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_fleet_telemetry_config: AsyncMock,
    mock_get_state: AsyncMock,
) -> None:
    """Match /state precision across stale polls, outage recovery and reconnect."""
    mock_fleet_telemetry_config.return_value = {
        "synced": True,
        "config": {"fields": {"Soc": {"interval_seconds": 60}}},
    }
    entry = await setup_platform(hass, [Platform.SENSOR])
    stream = entry.runtime_data.vehicles[0].stream_vehicle
    assert stream is not None
    set_stream_connected(stream, True)
    await hass.async_block_till_done(wait_background_tasks=True)
    entity_id = "sensor.test_battery_level"
    snapshot = deepcopy(TEST_VEHICLE_STATE_ONLINE)
    mock_get_state.return_value = snapshot
    timestamp = snapshot["charge_state"]["timestamp"]

    def report_soc(seconds: int, value: float) -> None:
        stream.handle_message(
            {
                "createdAt": datetime.fromtimestamp(
                    timestamp / 1000 + seconds, UTC
                ).isoformat(),
                "data": [{"key": "Soc", "value": {"doubleValue": value}}],
            }
        )

    async def poll(seconds: int) -> None:
        freezer.tick(seconds)
        async_fire_time_changed(hass)
        await hass.async_block_till_done(wait_background_tasks=True)

    report_soc(10, 75.4)
    set_stream_connected(stream, False)
    await poll(TESSIE_SYNC_INTERVAL)
    assert hass.states.get(entity_id).state == "75"
    snapshot["charge_state"]["timestamp"] += 20000
    snapshot["charge_state"]["usable_battery_level"] = 76
    await poll(STREAM_DISCONNECT_GRACE_PERIOD)
    assert float(hass.states.get(entity_id).state) == 76

    set_stream_connected(stream, True)
    await hass.async_block_till_done(wait_background_tasks=True)
    report_soc(15, 75.2)
    assert float(hass.states.get(entity_id).state) == 76
    report_soc(30, 76.6)
    snapshot["charge_state"]["timestamp"] += 20000
    snapshot["charge_state"]["usable_battery_level"] = 78
    await poll(TESSIE_SYNC_INTERVAL)
    assert hass.states.get(entity_id).state == "77"


async def test_optional_diagnostics_from_cache(
    hass: HomeAssistant, mock_get_state_of_all_vehicles: AsyncMock
) -> None:
    """Expose optional diagnostics when the cached vehicle supports them."""
    vehicles = deepcopy(TEST_STATE_OF_ALL_VEHICLES)
    state = vehicles["results"][0]["last_state"]
    state["charge_state"]["nominal_full_pack_energy"] = 71.5
    mock_get_state_of_all_vehicles.return_value = vehicles
    await setup_platform(hass, [Platform.SENSOR])
    assert hass.states.get("sensor.test_nominal_full_pack_energy").state == "71.5"
    assert hass.states.get("sensor.test_lifetime_energy_charged") is None
