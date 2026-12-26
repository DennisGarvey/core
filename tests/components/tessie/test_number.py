"""Test the Tessie number platform."""

from copy import deepcopy
from typing import Any
from unittest.mock import AsyncMock, patch

from freezegun.api import FrozenDateTimeFactory
from pytest_homeassistant.common import async_fire_time_changed
from syrupy.assertion import SnapshotAssertion

from homeassistant.components.number import (
    DOMAIN as NUMBER_DOMAIN,
    NumberService,
    NumberServiceArgument,
)
from homeassistant.components.tessie.const import STREAM_DISCONNECT_GRACE_PERIOD
from homeassistant.components.tessie.coordinator import TESSIE_SYNC_INTERVAL
from homeassistant.const import Platform, TargetKey
from homeassistant.core import HomeAssistant
from homeassistant.helpers import entity_registry as er

from .common import (
    TEST_RESPONSE,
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
        "homeassistant.components.tessie.number.set_charging_amps",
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
        mock_set_charging_amps.assert_called_once()
    assert hass.states.get(entity_id).state == "16.0"

    entity_id = "number.test_charge_limit"
    with patch(
        "homeassistant.components.tessie.number.set_charge_limit",
    ) as mock_set_charge_limit:
        await hass.services.async_call(
            NUMBER_DOMAIN,
            NumberService.SET_VALUE,
            {
                TargetKey.ENTITY_ID: [entity_id],
                NumberServiceArgument.VALUE: 80,
            },
            blocking=True,
        )
        mock_set_charge_limit.assert_called_once()
    assert hass.states.get(entity_id).state == "80.0"

    entity_id = "number.test_speed_limit"
    with patch(
        "homeassistant.components.tessie.number.set_speed_limit",
    ) as mock_set_speed_limit:
        await hass.services.async_call(
            NUMBER_DOMAIN,
            NumberService.SET_VALUE,
            {
                TargetKey.ENTITY_ID: [entity_id],
                NumberServiceArgument.VALUE: 60,
            },
            blocking=True,
        )
        mock_set_speed_limit.assert_called_once()
    assert hass.states.get(entity_id).state == "60.0"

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
        call.assert_called_once()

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
        call.assert_called_once()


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
    assert amps.state == "24.0"
    assert amps.attributes["max"] == 48.0
    assert hass.states.get("number.test_charge_limit").state == "85.0"
    assert hass.states.get("number.test_speed_limit").state == "75.0"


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
        "homeassistant.components.tessie.number.set_charge_limit", side_effect=set_limit
    ):
        await hass.services.async_call(
            NUMBER_DOMAIN,
            NumberService.SET_VALUE,
            {TargetKey.ENTITY_ID: entity_id, NumberServiceArgument.VALUE: 90},
            blocking=True,
        )
    assert hass.states.get(entity_id).state == "85.0"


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
        "homeassistant.components.tessie.number.set_charge_limit",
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
