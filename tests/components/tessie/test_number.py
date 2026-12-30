"""Test the Tessie number platform."""

from copy import deepcopy
from typing import Any
from unittest.mock import AsyncMock, patch

from freezegun.api import FrozenDateTimeFactory
import pytest
from pytest_homeassistant.common import async_fire_time_changed
from syrupy.assertion import SnapshotAssertion
from tesla_fleet_api.exceptions import UnsupportedVehicle

from homeassistant.components.number import (
    DOMAIN as NUMBER_DOMAIN,
    NumberService,
    NumberServiceArgument,
)
from homeassistant.components.tessie.const import STREAM_DISCONNECT_GRACE_PERIOD
from homeassistant.components.tessie.coordinator import TESSIE_SYNC_INTERVAL
from homeassistant.const import Platform, TargetKey, UnitOfSpeed
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import entity_registry as er

from .common import (
    ERROR_UNKNOWN,
    TEST_RESPONSE,
    TEST_RESPONSE_ERROR,
    TEST_VEHICLE_STATE_ONLINE,
    assert_entities,
    set_stream_connected,
    setup_platform,
)


async def test_numbers(
    hass: HomeAssistant, snapshot: SnapshotAssertion, entity_registry: er.EntityRegistry
) -> None:
    """Tests that the number entities are correct."""

    entry = await setup_platform(hass, [Platform.NUMBER])

    assert_entities(hass, entry.entry_id, entity_registry, snapshot)

    # Test number set value functions
    entity_id = "number.test_charge_current"
    with patch(
        "tesla_fleet_api.tessie.Vehicle.tessie_set_charging_amps",
        return_value=TEST_RESPONSE,
    ) as mock_set_charging_amps:
        await hass.services.async_call(
            NUMBER_DOMAIN,
            NumberService.SET_VALUE,
            {
                TargetKey.ENTITY_ID: [entity_id],
                NumberServiceArgument.VALUE: 16,
            },
            blocking=True,
        )
        mock_set_charging_amps.assert_awaited_once_with(amps=16)
    assert hass.states.get(entity_id).state == "16"

    entity_id = "number.test_charge_limit"
    with patch(
        "tesla_fleet_api.tessie.Vehicle.set_charge_limit",
        return_value=TEST_RESPONSE,
    ) as mock_set_charge_limit:
        await hass.services.async_call(
            NUMBER_DOMAIN,
            NumberService.SET_VALUE,
            {
                TargetKey.ENTITY_ID: [entity_id],
                NumberServiceArgument.VALUE: 85.7,
            },
            blocking=True,
        )
        mock_set_charge_limit.assert_awaited_once_with(percent=85)
    assert hass.states.get(entity_id).state == "85"

    entity_id = "number.energy_site_backup_reserve"
    with patch(
        "tesla_fleet_api.tessie.EnergySite.backup",
        return_value=TEST_RESPONSE,
    ) as call:
        await hass.services.async_call(
            NUMBER_DOMAIN,
            NumberService.SET_VALUE,
            {
                TargetKey.ENTITY_ID: entity_id,
                NumberServiceArgument.VALUE: 80,
            },
            blocking=True,
        )
        state = hass.states.get(entity_id)
        assert state.state == "80"
        call.assert_awaited_once_with(80)

    entity_id = "number.energy_site_off_grid_reserve"
    with patch(
        "tesla_fleet_api.tessie.EnergySite.off_grid_vehicle_charging_reserve",
        return_value=TEST_RESPONSE,
    ) as call:
        await hass.services.async_call(
            NUMBER_DOMAIN,
            NumberService.SET_VALUE,
            {
                TargetKey.ENTITY_ID: entity_id,
                NumberServiceArgument.VALUE: 88,
            },
            blocking=True,
        )
        state = hass.states.get(entity_id)
        assert state.state == "88"
        call.assert_awaited_once_with(88)


@pytest.mark.parametrize(
    ("unit", "mph", "expected"),
    [
        (UnitOfSpeed.KILOMETERS_PER_HOUR, 110, 177.0),
        (UnitOfSpeed.METERS_PER_SECOND, 111, 49.6),
    ],
)
async def test_speed_limit_round_trip(
    hass: HomeAssistant,
    entity_registry: er.EntityRegistry,
    unit: UnitOfSpeed,
    mph: int,
    expected: float,
) -> None:
    """Setting the displayed limit preserves the whole mph value."""
    await setup_platform(hass, [Platform.NUMBER])
    entity_id = "number.test_speed_limit"

    async def set_limit(value: float) -> None:
        with patch(
            "tesla_fleet_api.tessie.Vehicle.set_speed_limit",
            return_value=TEST_RESPONSE,
        ) as mock_set_speed_limit:
            await hass.services.async_call(
                NUMBER_DOMAIN,
                NumberService.SET_VALUE,
                {
                    TargetKey.ENTITY_ID: [entity_id],
                    NumberServiceArgument.VALUE: value,
                },
                blocking=True,
            )
            mock_set_speed_limit.assert_awaited_once_with(mph=mph)

    await set_limit(mph)
    assert float(hass.states.get(entity_id).state) == mph
    entity_registry.async_update_entity_options(
        entity_id, NUMBER_DOMAIN, {"unit_of_measurement": unit}
    )
    await hass.async_block_till_done()
    displayed = float(hass.states.get(entity_id).state)
    await set_limit(displayed)
    assert displayed == expected
    assert float(hass.states.get(entity_id).state) == expected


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
    ("entity_id", "method", "value", "kwargs"),
    [
        pytest.param(
            "number.test_charge_current",
            "tessie_set_charging_amps",
            16,
            {"amps": 16},
            id="charge_current",
        ),
        pytest.param(
            "number.test_charge_limit",
            "set_charge_limit",
            85,
            {"percent": 85},
            id="charge_limit",
        ),
        pytest.param(
            "number.test_speed_limit",
            "set_speed_limit",
            60,
            {"mph": 60},
            id="speed_limit",
        ),
    ],
)
async def test_number_errors(
    hass: HomeAssistant,
    entity_id: str,
    method: str,
    value: float,
    kwargs: dict[str, int],
    failure: Exception | dict[str, Any],
    translation_key: str,
) -> None:
    """Tests that number command errors are handled."""

    await setup_platform(hass, [Platform.NUMBER])
    initial_state = hass.states.get(entity_id).state

    with (
        patch(
            f"tesla_fleet_api.tessie.Vehicle.{method}",
            side_effect=[failure],
        ) as call,
        pytest.raises(HomeAssistantError) as error,
    ):
        await hass.services.async_call(
            NUMBER_DOMAIN,
            NumberService.SET_VALUE,
            {
                TargetKey.ENTITY_ID: entity_id,
                NumberServiceArgument.VALUE: value,
            },
            blocking=True,
        )
    call.assert_awaited_once_with(**kwargs)
    assert error.value.translation_domain == "tessie"
    assert error.value.translation_key == translation_key
    assert hass.states.get(entity_id).state == initial_state


async def test_streaming_numbers(
    hass: HomeAssistant,
    mock_fleet_telemetry_config: AsyncMock,
) -> None:
    """Test vehicle number entities updated via Fleet Telemetry."""
    mock_fleet_telemetry_config.return_value = {
        "synced": True,
        "config": {
            "fields": {
                "ChargeCurrentRequest": {"interval_seconds": 60},
                "ChargeCurrentRequestMax": {"interval_seconds": 60},
                "ChargeLimitSoc": {"interval_seconds": 1},
                "CurrentLimitMph": {"interval_seconds": 1},
            }
        },
    }

    entry = await setup_platform(hass, [Platform.NUMBER])
    vehicle = entry.runtime_data.vehicles[0]
    assert vehicle.stream_vehicle is not None

    vehicle.stream_vehicle.handle_message(
        {
            "data": [
                {"key": "ChargeCurrentRequest", "value": {"intValue": 24}},
                {"key": "ChargeCurrentRequestMax", "value": {"intValue": 48}},
                {"key": "ChargeLimitSoc", "value": {"intValue": 85}},
                {"key": "CurrentLimitMph", "value": {"doubleValue": 75.0}},
            ]
        }
    )
    await hass.async_block_till_done()

    amps = hass.states.get("number.test_charge_current")
    assert amps is not None
    assert amps.state == "24"
    assert amps.attributes["max"] == 48
    assert hass.states.get("number.test_charge_limit").state == "85"
    assert hass.states.get("number.test_speed_limit").state == "75"


async def test_charge_limit_during_command(
    hass: HomeAssistant, mock_fleet_telemetry_config: AsyncMock
) -> None:
    """A live reading during the command supersedes its optimistic value."""
    mock_fleet_telemetry_config.return_value = {
        "synced": True,
        "config": {"fields": {"ChargeLimitSoc": {"interval_seconds": 1}}},
    }
    entry = await setup_platform(hass, [Platform.NUMBER])
    stream = entry.runtime_data.vehicles[0].stream_vehicle
    assert stream is not None
    set_stream_connected(stream, True)
    await hass.async_block_till_done(wait_background_tasks=True)

    async def set_limit(**kwargs: Any) -> dict[str, bool]:
        stream.handle_message(
            {
                "createdAt": "2026-01-01T00:00:00Z",
                "data": [{"key": "ChargeLimitSoc", "value": {"intValue": 85}}],
            }
        )
        return TEST_RESPONSE

    entity_id = "number.test_charge_limit"
    with patch(
        "tesla_fleet_api.tessie.Vehicle.set_charge_limit", side_effect=set_limit
    ):
        await hass.services.async_call(
            NUMBER_DOMAIN,
            NumberService.SET_VALUE,
            {TargetKey.ENTITY_ID: entity_id, NumberServiceArgument.VALUE: 90},
            blocking=True,
        )
    assert hass.states.get(entity_id).state == "85"


async def test_charge_limit_during_outage(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_fleet_telemetry_config: AsyncMock,
    mock_get_state: AsyncMock,
) -> None:
    """Keep a successful limit until a newer observation supersedes it."""
    mock_fleet_telemetry_config.return_value = {
        "synced": True,
        "config": {"fields": {"ChargeLimitSoc": {"interval_seconds": 1}}},
    }
    await setup_platform(hass, [Platform.NUMBER])
    entity_id = "number.test_charge_limit"
    with patch(
        "tesla_fleet_api.tessie.Vehicle.set_charge_limit",
        return_value=TEST_RESPONSE,
    ):
        await hass.services.async_call(
            NUMBER_DOMAIN,
            NumberService.SET_VALUE,
            {TargetKey.ENTITY_ID: entity_id, NumberServiceArgument.VALUE: 90},
            blocking=True,
        )
    snapshot = deepcopy(TEST_VEHICLE_STATE_ONLINE)
    snapshot["charge_state"]["charge_limit_soc"] = 75
    mock_get_state.return_value = snapshot
    freezer.tick(2 * STREAM_DISCONNECT_GRACE_PERIOD)
    async_fire_time_changed(hass)
    await hass.async_block_till_done(wait_background_tasks=True)
    assert float(hass.states.get(entity_id).state) == 90

    snapshot["charge_state"]["timestamp"] += 10000
    snapshot["charge_state"]["charge_limit_soc"] = 85
    freezer.tick(TESSIE_SYNC_INTERVAL)
    async_fire_time_changed(hass)
    await hass.async_block_till_done(wait_background_tasks=True)
    assert float(hass.states.get(entity_id).state) == 85
