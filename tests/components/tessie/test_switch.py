"""Test the Tessie switch platform."""

from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from syrupy.assertion import SnapshotAssertion
from tesla_fleet_api.exceptions import UnsupportedVehicle

from homeassistant.components.switch import DOMAIN as SWITCH_DOMAIN, SwitchService
from homeassistant.components.tessie.switch import DESCRIPTIONS
from homeassistant.const import STATE_OFF, STATE_ON, STATE_UNKNOWN, Platform, TargetKey
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.typing import StateType

from .common import (
    ERROR_UNKNOWN,
    RESPONSE_OK,
    TEST_RESPONSE,
    TEST_RESPONSE_ERROR,
    assert_entities,
    setup_platform,
)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("Starting", True),
        ("Charging", True),
        ("Stopped", False),
        (True, True),
        (False, False),
        ("Unexpected", False),
        (None, False),
    ],
)
def test_charge_switch_state(value: StateType, expected: bool) -> None:
    """Test charging switch state conversion."""
    description = next(
        description
        for description in DESCRIPTIONS
        if description.key == "charge_state_charging_state"
    )
    assert description.value_func(value) is expected


async def test_switches(
    hass: HomeAssistant, snapshot: SnapshotAssertion, entity_registry: er.EntityRegistry
) -> None:
    """Tests that the switch entities are correct."""

    entry = await setup_platform(hass, [Platform.SWITCH])

    assert_entities(hass, entry.entry_id, entity_registry, snapshot)

    entity_id = "switch.test_charge"
    with patch(
        "tesla_fleet_api.tessie.Vehicle.start_charging",
        return_value=TEST_RESPONSE,
    ) as mock_start_charging:
        # Test Switch On
        await hass.services.async_call(
            SWITCH_DOMAIN,
            SwitchService.TURN_ON,
            {TargetKey.ENTITY_ID: [entity_id]},
            blocking=True,
        )
        mock_start_charging.assert_awaited_once_with()
    assert hass.states.get(entity_id) == snapshot(name=SwitchService.TURN_ON)

    with patch(
        "tesla_fleet_api.tessie.Vehicle.stop_charging",
        return_value=TEST_RESPONSE,
    ) as mock_stop_charging:
        # Test Switch Off
        await hass.services.async_call(
            SWITCH_DOMAIN,
            SwitchService.TURN_OFF,
            {TargetKey.ENTITY_ID: [entity_id]},
            blocking=True,
        )
        mock_stop_charging.assert_awaited_once_with()

    assert hass.states.get(entity_id) == snapshot(name=SwitchService.TURN_OFF)


@pytest.mark.usefixtures("entity_registry_enabled_by_default")
@pytest.mark.parametrize(
    ("name", "on", "off"),
    [
        ("test_defrost_mode", "start_max_defrost", "stop_max_defrost"),
        ("test_sentry_mode", "enable_sentry", "disable_sentry"),
        ("test_valet_mode", "enable_valet", "disable_valet"),
        (
            "test_steering_wheel_heater",
            "start_steering_wheel_heater",
            "stop_steering_wheel_heater",
        ),
        ("test_charge", "start_charging", "stop_charging"),
    ],
)
async def test_vehicle_switch_services(
    hass: HomeAssistant, name: str, on: str, off: str
) -> None:
    """Tests that the vehicle switch service calls work."""

    await setup_platform(hass, [Platform.SWITCH])

    entity_id = f"switch.{name}"
    with patch(
        f"tesla_fleet_api.tessie.Vehicle.{on}",
        return_value=TEST_RESPONSE,
    ) as call:
        await hass.services.async_call(
            SWITCH_DOMAIN,
            SwitchService.TURN_ON,
            {TargetKey.ENTITY_ID: entity_id},
            blocking=True,
        )
        state = hass.states.get(entity_id)
        assert state.state == STATE_ON
        call.assert_awaited_once_with()

    with patch(
        f"tesla_fleet_api.tessie.Vehicle.{off}",
        return_value=TEST_RESPONSE,
    ) as call:
        await hass.services.async_call(
            SWITCH_DOMAIN,
            SwitchService.TURN_OFF,
            {TargetKey.ENTITY_ID: entity_id},
            blocking=True,
        )
        state = hass.states.get(entity_id)
        assert state.state == STATE_OFF
        call.assert_awaited_once_with()


@pytest.mark.usefixtures("entity_registry_enabled_by_default")
@pytest.mark.parametrize(
    ("name", "on", "off", "on_kwargs", "off_kwargs"),
    [
        pytest.param(
            "energy_site_storm_watch",
            "storm_mode",
            "storm_mode",
            {"enabled": True},
            {"enabled": False},
            id="storm_watch",
        ),
        pytest.param(
            "energy_site_allow_charging_from_grid",
            "grid_import_export",
            "grid_import_export",
            {"disallow_charge_from_grid_with_solar_installed": False},
            {"disallow_charge_from_grid_with_solar_installed": True},
            id="allow_charging_from_grid",
        ),
    ],
)
async def test_switch_services(
    hass: HomeAssistant,
    name: str,
    on: str,
    off: str,
    on_kwargs: dict[str, bool],
    off_kwargs: dict[str, bool],
) -> None:
    """Tests that the switch service calls work."""

    await setup_platform(hass, [Platform.SWITCH])

    entity_id = f"switch.{name}"
    with patch(
        f"tesla_fleet_api.tessie.EnergySite.{on}",
        return_value=RESPONSE_OK,
    ) as call:
        await hass.services.async_call(
            SWITCH_DOMAIN,
            SwitchService.TURN_ON,
            {TargetKey.ENTITY_ID: entity_id},
            blocking=True,
        )
        state = hass.states.get(entity_id)
        assert state.state == STATE_ON
        call.assert_awaited_once_with(**on_kwargs)

    with patch(
        f"tesla_fleet_api.tessie.EnergySite.{off}",
        return_value=RESPONSE_OK,
    ) as call:
        await hass.services.async_call(
            SWITCH_DOMAIN,
            SwitchService.TURN_OFF,
            {TargetKey.ENTITY_ID: entity_id},
            blocking=True,
        )
        state = hass.states.get(entity_id)
        assert state.state == STATE_OFF
        call.assert_awaited_once_with(**off_kwargs)


@pytest.mark.parametrize(
    ("failure", "translation_key"),
    [
        pytest.param(ERROR_UNKNOWN, "cannot_connect", id="connection"),
        pytest.param(UnsupportedVehicle(), "command_failed", id="unsupported"),
        pytest.param(TEST_RESPONSE_ERROR, "command_failed", id="rejected"),
        pytest.param(
            {"response": TEST_RESPONSE_ERROR}, "command_failed", id="fleet_rejected"
        ),
    ],
)
@pytest.mark.parametrize(
    ("entity_id", "service", "method"),
    [
        pytest.param(
            "switch.test_defrost_mode",
            SwitchService.TURN_ON,
            "start_max_defrost",
            id="turn_on",
        ),
        pytest.param(
            "switch.test_charge",
            SwitchService.TURN_OFF,
            "stop_charging",
            id="turn_off",
        ),
    ],
)
async def test_vehicle_switch_errors(
    hass: HomeAssistant,
    entity_id: str,
    service: SwitchService,
    method: str,
    failure: Exception | dict[str, Any],
    translation_key: str,
) -> None:
    """Tests that vehicle switch command errors are handled."""

    await setup_platform(hass, [Platform.SWITCH])
    initial_state = hass.states.get(entity_id).state

    with (
        patch(
            f"tesla_fleet_api.tessie.Vehicle.{method}",
            side_effect=[failure],
        ) as call,
        pytest.raises(HomeAssistantError) as error,
    ):
        await hass.services.async_call(
            SWITCH_DOMAIN,
            service,
            {TargetKey.ENTITY_ID: entity_id},
            blocking=True,
        )
    call.assert_awaited_once_with()
    assert error.value.translation_domain == "tessie"
    assert error.value.translation_key == translation_key
    assert hass.states.get(entity_id).state == initial_state


async def test_streaming_switches(
    hass: HomeAssistant,
    mock_fleet_telemetry_config: AsyncMock,
) -> None:
    """Test vehicle switches updated via Fleet Telemetry."""
    mock_fleet_telemetry_config.return_value = {
        "synced": True,
        "config": {
            "fields": {
                "DefrostMode": {"interval_seconds": 1},
                "SentryMode": {"interval_seconds": 1},
                "ValetModeEnabled": {"interval_seconds": 1},
                "HvacSteeringWheelHeatLevel": {"interval_seconds": 1},
                "DetailedChargeState": {"interval_seconds": 1},
            }
        },
    }

    entry = await setup_platform(hass, [Platform.SWITCH])
    vehicle = entry.runtime_data.vehicles[0]
    assert vehicle.stream_vehicle is not None

    vehicle.stream_vehicle.handle_message(
        {
            "data": [
                {
                    "key": "SentryMode",
                    "value": {"sentryModeStateValue": "SentryModeStateOff"},
                },
                {"key": "ValetModeEnabled", "value": {"booleanValue": True}},
                {
                    "key": "DetailedChargeState",
                    "value": {
                        "detailedChargeStateValue": "DetailedChargeStateCharging"
                    },
                },
            ]
        }
    )
    await hass.async_block_till_done()

    assert hass.states.get("switch.test_sentry_mode").state == STATE_OFF
    assert hass.states.get("switch.test_valet_mode").state == STATE_ON
    assert hass.states.get("switch.test_charge").state == STATE_ON

    vehicle.stream_vehicle.handle_message(
        {
            "data": [
                {
                    "key": "DefrostMode",
                    "value": {"defrostModeValue": "DefrostModeStateMax"},
                },
                {
                    "key": "SentryMode",
                    "value": {"sentryModeStateValue": "SentryModeStateArmed"},
                },
                {"key": "HvacSteeringWheelHeatLevel", "value": {"intValue": 3}},
            ]
        }
    )
    assert hass.states.get("switch.test_defrost_mode").state == STATE_ON
    assert hass.states.get("switch.test_sentry_mode").state == STATE_ON
    assert hass.states.get("switch.test_steering_wheel_heater").state == STATE_ON

    vehicle.stream_vehicle.handle_message(
        {
            "data": [
                {
                    "key": "DefrostMode",
                    "value": {"defrostModeValue": "DefrostModeStateAutoDefog"},
                },
                {"key": "HvacSteeringWheelHeatLevel", "value": {"intValue": 4}},
            ]
        }
    )
    assert hass.states.get("switch.test_defrost_mode").state == STATE_OFF
    assert hass.states.get("switch.test_steering_wheel_heater").state == STATE_ON

    vehicle.stream_vehicle.handle_message(
        {
            "data": [
                {
                    "key": "DefrostMode",
                    "value": {"defrostModeValue": "DefrostModeStateNormal"},
                },
                {"key": "HvacSteeringWheelHeatLevel", "value": {"stringValue": "4"}},
            ]
        }
    )
    assert hass.states.get("switch.test_defrost_mode").state == STATE_ON
    assert hass.states.get("switch.test_steering_wheel_heater").state == STATE_ON

    vehicle.stream_vehicle.handle_message(
        {
            "data": [
                {
                    "key": "DefrostMode",
                    "value": {"defrostModeValue": "DefrostModeStateUnknown"},
                },
                {
                    "key": "SentryMode",
                    "value": {"sentryModeStateValue": "SentryModeStateUnknown"},
                },
                {
                    "key": "HvacSteeringWheelHeatLevel",
                    "value": {"stringValue": "Unknown"},
                },
            ]
        }
    )
    assert hass.states.get("switch.test_defrost_mode").state == STATE_UNKNOWN
    assert hass.states.get("switch.test_sentry_mode").state == STATE_UNKNOWN
    assert hass.states.get("switch.test_steering_wheel_heater").state == STATE_UNKNOWN


@pytest.mark.parametrize(
    ("value", "expected_state"),
    [
        pytest.param({"intValue": 0}, STATE_OFF, id="off"),
        pytest.param({"intValue": 4}, STATE_ON, id="level_four"),
        pytest.param({"stringValue": "0"}, STATE_OFF, id="string_off"),
        pytest.param({"stringValue": "4"}, STATE_ON, id="string_level_four"),
        pytest.param({"stringValue": "Low"}, STATE_ON, id="low"),
        pytest.param({"stringValue": "Off"}, STATE_OFF, id="off_mode"),
        pytest.param({"intValue": -1}, STATE_UNKNOWN, id="negative"),
        pytest.param({"doubleValue": 3.5}, STATE_UNKNOWN, id="fractional"),
        pytest.param({"stringValue": "SNA"}, STATE_UNKNOWN, id="signal_unavailable"),
    ],
)
async def test_streaming_steering_wheel_heat_levels(
    hass: HomeAssistant,
    mock_fleet_telemetry_config: AsyncMock,
    value: dict[str, Any],
    expected_state: str,
) -> None:
    """Test steering wheel heater levels and unknown values."""
    mock_fleet_telemetry_config.return_value = {
        "synced": True,
        "config": {"fields": {"HvacSteeringWheelHeatLevel": {"interval_seconds": 1}}},
    }
    entry = await setup_platform(hass, [Platform.SWITCH])
    stream = entry.runtime_data.vehicles[0].stream_vehicle
    assert stream is not None
    stream.handle_message(
        {
            "data": [
                {"key": "HvacSteeringWheelHeatLevel", "value": value},
            ]
        }
    )
    await hass.async_block_till_done()
    assert hass.states.get("switch.test_steering_wheel_heater").state == expected_state
