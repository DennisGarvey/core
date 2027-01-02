"""Test the Tessie binary sensor platform."""

from copy import deepcopy
from datetime import timedelta
from unittest.mock import AsyncMock

from freezegun.api import FrozenDateTimeFactory
import pytest
from pytest_homeassistant.common import async_fire_time_changed
from syrupy.assertion import SnapshotAssertion

from homeassistant.components.tessie.binary_sensor import VEHICLE_DESCRIPTIONS
from homeassistant.components.tessie.const import STREAM_DISCONNECT_GRACE_PERIOD
from homeassistant.const import (
    STATE_OFF,
    STATE_ON,
    STATE_UNAVAILABLE,
    STATE_UNKNOWN,
    Platform,
)
from homeassistant.core import HomeAssistant
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.typing import StateType

from .common import (
    TEST_STATE_OF_ALL_VEHICLES,
    assert_entities,
    set_stream_connected,
    setup_platform,
)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("Charging", True),
        ("Stopped", False),
        (True, True),
        (False, False),
        ("Unexpected", False),
    ],
)
def test_charging_binary_sensor_state(value: StateType, expected: bool) -> None:
    """Test charging binary sensor state conversion."""
    description = next(
        description
        for description in VEHICLE_DESCRIPTIONS
        if description.key == "charge_state_charging_state"
    )
    assert description.is_on(value) is expected


@pytest.mark.usefixtures("entity_registry_enabled_by_default")
async def test_binary_sensors(
    hass: HomeAssistant, snapshot: SnapshotAssertion, entity_registry: er.EntityRegistry
) -> None:
    """Tests that the binary sensor entities are correct."""

    entry = await setup_platform(hass, [Platform.BINARY_SENSOR])

    assert_entities(hass, entry.entry_id, entity_registry, snapshot)


@pytest.mark.usefixtures("entity_registry_enabled_by_default")
async def test_streaming_binary_sensors(
    hass: HomeAssistant,
    mock_fleet_telemetry_config: AsyncMock,
) -> None:
    """Test vehicle binary sensors updated via Fleet Telemetry."""
    payloads = {
        "BatteryHeaterOn": {"booleanValue": True},
        "HvacSteeringWheelHeatAuto": {"booleanValue": True},
        "FdWindow": {"windowStateValue": "WindowStateOpened"},
        "FpWindow": {"windowStateValue": "WindowStateOpened"},
        "RdWindow": {"windowStateValue": "WindowStateOpened"},
        "RpWindow": {"windowStateValue": "WindowStateClosed"},
        "DoorState": {
            "doorValue": {
                "DriverFront": True,
                "PassengerFront": False,
                "DriverRear": True,
                "PassengerRear": False,
            }
        },
        "DriverSeatOccupied": {"booleanValue": True},
        "HomelinkNearby": {"booleanValue": True},
        "FastChargerPresent": {"booleanValue": True},
        "PinToDriveEnabled": {"booleanValue": True},
        "SpeedLimitMode": {"booleanValue": True},
        "AutoSeatClimateLeft": {"booleanValue": True},
        "AutoSeatClimateRight": {"booleanValue": False},
        "PreconditioningEnabled": {"booleanValue": True},
        "DetailedChargeState": {
            "detailedChargeStateValue": "DetailedChargeStateCharging"
        },
        "CabinOverheatProtectionMode": {
            "cabinOverheatProtectionModeValue": "CabinOverheatProtectionModeStateOn"
        },
    }
    mock_fleet_telemetry_config.return_value = {
        "synced": True,
        "config": {"fields": {key: {"interval_seconds": 1} for key in payloads}},
    }

    entry = await setup_platform(hass, [Platform.BINARY_SENSOR])
    vehicle = entry.runtime_data.vehicles[0]
    assert vehicle.stream_vehicle is not None

    vehicle.stream_vehicle.handle_message(
        {"data": [{"key": key, "value": value} for key, value in payloads.items()]}
    )
    await hass.async_block_till_done()

    expected = {
        "binary_sensor.test_battery_heater": STATE_ON,
        "binary_sensor.test_auto_steering_wheel_heater": STATE_ON,
        "binary_sensor.test_front_driver_window": STATE_ON,
        "binary_sensor.test_front_passenger_window": STATE_ON,
        "binary_sensor.test_rear_driver_window": STATE_ON,
        "binary_sensor.test_rear_passenger_window": STATE_OFF,
        "binary_sensor.test_front_driver_door": STATE_ON,
        "binary_sensor.test_front_passenger_door": STATE_OFF,
        "binary_sensor.test_rear_driver_door": STATE_ON,
        "binary_sensor.test_rear_passenger_door": STATE_OFF,
        "binary_sensor.test_driver_seat_occupied": STATE_ON,
        "binary_sensor.test_homelink_nearby": STATE_ON,
        "binary_sensor.test_fast_charger": STATE_ON,
        "binary_sensor.test_pin_to_drive": STATE_ON,
        "binary_sensor.test_speed_limit_mode": STATE_ON,
        "binary_sensor.test_auto_seat_climate_left": STATE_ON,
        "binary_sensor.test_auto_seat_climate_right": STATE_OFF,
        "binary_sensor.test_preconditioning_enabled": STATE_ON,
        "binary_sensor.test_charging": STATE_ON,
        "binary_sensor.test_cabin_overheat_protection": STATE_ON,
    }
    assert {key: hass.states.get(key).state for key in expected} == expected

    vehicle.stream_vehicle.ingest({"DetailedChargeState": "DetailedChargeStateUnknown"})
    assert hass.states.get("binary_sensor.test_charging").state == STATE_UNKNOWN


@pytest.mark.usefixtures("entity_registry_enabled_by_default")
async def test_driver_occupancy_after_disconnect(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_fleet_telemetry_config: AsyncMock,
    mock_get_state: AsyncMock,
) -> None:
    """Stream-only occupancy requires a new reading after a prolonged outage."""
    mock_fleet_telemetry_config.return_value = {
        "synced": True,
        "config": {"fields": {"DriverSeatOccupied": {"interval_seconds": 1}}},
    }
    entry = await setup_platform(hass, [Platform.BINARY_SENSOR])
    stream = entry.runtime_data.vehicles[0].stream_vehicle
    assert stream is not None
    entity_id = "binary_sensor.test_driver_seat_occupied"
    set_stream_connected(stream, True)
    assert hass.states.get(entity_id).state == STATE_UNKNOWN
    stream.handle_message(
        {
            "isResend": True,
            "data": [{"key": "DriverSeatOccupied", "value": {"booleanValue": False}}],
        }
    )
    assert hass.states.get(entity_id).state == STATE_UNKNOWN
    stream.handle_message(
        {
            "createdAt": "2026-01-01T00:00:00Z",
            "data": [{"key": "DriverSeatOccupied", "value": {"booleanValue": True}}],
        }
    )
    set_stream_connected(stream, False)
    assert hass.states.get(entity_id).state == STATE_ON
    freezer.tick(timedelta(seconds=STREAM_DISCONNECT_GRACE_PERIOD))
    async_fire_time_changed(hass)
    await hass.async_block_till_done(wait_background_tasks=True)
    assert hass.states.get(entity_id).state == STATE_UNAVAILABLE

    mock_get_state.reset_mock()
    set_stream_connected(stream, True)
    await hass.async_block_till_done(wait_background_tasks=True)
    mock_get_state.assert_not_awaited()
    assert hass.states.get(entity_id).state == STATE_UNAVAILABLE
    stream.handle_message(
        {
            "createdAt": "2026-01-01T00:02:00Z",
            "data": [{"key": "DriverSeatOccupied", "value": {"booleanValue": False}}],
        }
    )
    assert hass.states.get(entity_id).state == STATE_OFF


@pytest.mark.parametrize(
    "cable",
    [
        {"cableTypeValue": "CableTypeUnknown"},
        {"cableTypeValue": "CableTypeSNA"},
        {"invalid": True},
    ],
)
async def test_charging_status(
    hass: HomeAssistant,
    mock_fleet_telemetry_config: AsyncMock,
    cable: dict[str, str | bool],
) -> None:
    """Handle cable disconnection and the independent scheduled charging flag."""
    mock_fleet_telemetry_config.return_value = {
        "synced": True,
        "config": {
            "fields": {
                "ChargingCableType": {"interval_seconds": 1},
                "ScheduledChargingMode": {"interval_seconds": 1},
                "ScheduledChargingPending": {"interval_seconds": 1},
            }
        },
    }
    entry = await setup_platform(hass, [Platform.BINARY_SENSOR])
    stream = entry.runtime_data.vehicles[0].stream_vehicle
    assert stream is not None
    stream.handle_message(
        {
            "data": [
                {
                    "key": "ChargingCableType",
                    "value": {"cableTypeValue": "CableTypeIEC"},
                },
                {"key": "ScheduledChargingPending", "value": {"booleanValue": True}},
            ]
        }
    )
    assert hass.states.get("binary_sensor.test_charge_cable").state == STATE_ON
    assert (
        hass.states.get("binary_sensor.test_scheduled_charging_pending").state
        == STATE_ON
    )
    stream.handle_message(
        {
            "data": [
                {"key": "ChargingCableType", "value": cable},
                {
                    "key": "ScheduledChargingMode",
                    "value": {
                        "scheduledChargingModeValue": "ScheduledChargingModeStartAt"
                    },
                },
                {"key": "ScheduledChargingPending", "value": {"booleanValue": False}},
            ]
        }
    )
    assert hass.states.get("binary_sensor.test_charge_cable").state == STATE_OFF
    assert (
        hass.states.get("binary_sensor.test_scheduled_charging_pending").state
        == STATE_OFF
    )


async def test_optional_diagnostics_from_cache(
    hass: HomeAssistant, mock_get_state_of_all_vehicles: AsyncMock
) -> None:
    """Expose optional flags only when the cached vehicle reports them."""
    vehicles = deepcopy(TEST_STATE_OF_ALL_VEHICLES)
    vehicles["results"][0]["last_state"]["vehicle_state"]["pin_to_drive_enabled"] = (
        False
    )
    mock_get_state_of_all_vehicles.return_value = vehicles
    await setup_platform(hass, [Platform.BINARY_SENSOR])
    assert hass.states.get("binary_sensor.test_pin_to_drive").state == STATE_OFF
    assert hass.states.get("binary_sensor.test_homelink_nearby") is None
