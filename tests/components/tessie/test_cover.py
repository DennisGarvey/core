"""Test the Tessie cover platform."""

from copy import deepcopy
from datetime import timedelta
from unittest.mock import AsyncMock, patch

from freezegun.api import FrozenDateTimeFactory
import pytest
from pytest_homeassistant.common import async_fire_time_changed
from syrupy.assertion import SnapshotAssertion

from homeassistant.components.cover import (
    DOMAIN as COVER_DOMAIN,
    CoverService,
    CoverState,
)
from homeassistant.components.tessie.const import STREAM_DISCONNECT_GRACE_PERIOD
from homeassistant.const import STATE_UNKNOWN, Platform, TargetKey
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


async def test_covers(
    hass: HomeAssistant,
    snapshot: SnapshotAssertion,
    entity_registry: er.EntityRegistry,
) -> None:
    """Tests that the window cover entity is correct."""

    entry = await setup_platform(hass, [Platform.COVER])

    assert_entities(hass, entry.entry_id, entity_registry, snapshot)

    for entity_id, openfunc, closefunc in (
        ("cover.test_vent_windows", "vent_windows", "close_windows"),
        ("cover.test_charge_port_door", "open_unlock_charge_port", "close_charge_port"),
        ("cover.test_frunk", "open_front_trunk", False),
        ("cover.test_trunk", "open_close_rear_trunk", "open_close_rear_trunk"),
        ("cover.test_sunroof", "vent_sunroof", "close_sunroof"),
    ):
        # Test open windows
        if openfunc:
            with patch(
                f"homeassistant.components.tessie.cover.{openfunc}",
                return_value=TEST_RESPONSE,
            ) as mock_open:
                await hass.services.async_call(
                    COVER_DOMAIN,
                    CoverService.OPEN,
                    {TargetKey.ENTITY_ID: [entity_id]},
                    blocking=True,
                )
                mock_open.assert_called_once()
            assert hass.states.get(entity_id).state == CoverState.OPEN

        # Test close windows
        if closefunc:
            with patch(
                f"homeassistant.components.tessie.cover.{closefunc}",
                return_value=TEST_RESPONSE,
            ) as mock_close:
                await hass.services.async_call(
                    COVER_DOMAIN,
                    CoverService.CLOSE,
                    {TargetKey.ENTITY_ID: [entity_id]},
                    blocking=True,
                )
                mock_close.assert_called_once()
            assert hass.states.get(entity_id).state == CoverState.CLOSED


async def test_errors(hass: HomeAssistant) -> None:
    """Tests errors are handled."""

    await setup_platform(hass, [Platform.COVER])
    entity_id = "cover.test_charge_port_door"

    # Test setting cover open with unknown error
    with (
        patch(
            "homeassistant.components.tessie.cover.open_unlock_charge_port",
            side_effect=ERROR_UNKNOWN,
        ) as mock_set,
        pytest.raises(HomeAssistantError) as error,
    ):
        await hass.services.async_call(
            COVER_DOMAIN,
            CoverService.OPEN,
            {TargetKey.ENTITY_ID: [entity_id]},
            blocking=True,
        )
    mock_set.assert_called_once()
    assert error.value.__cause__ == ERROR_UNKNOWN
    assert error.value.translation_domain == "tessie"
    assert error.value.translation_key == "cannot_connect"

    # Test setting cover open with unknown error
    with (
        patch(
            "homeassistant.components.tessie.cover.open_unlock_charge_port",
            return_value=TEST_RESPONSE_ERROR,
        ) as mock_set,
        pytest.raises(HomeAssistantError) as error,
    ):
        await hass.services.async_call(
            COVER_DOMAIN,
            CoverService.OPEN,
            {TargetKey.ENTITY_ID: [entity_id]},
            blocking=True,
        )
    mock_set.assert_called_once()
    assert str(error.value) == f"Command failed, {TEST_RESPONSE_ERROR['reason']}"


async def test_streaming_covers(
    hass: HomeAssistant,
    mock_fleet_telemetry_config: AsyncMock,
) -> None:
    """Test cover entities updated via Fleet Telemetry."""
    mock_fleet_telemetry_config.return_value = {
        "synced": True,
        "config": {
            "fields": {
                "FdWindow": {"interval_seconds": 1},
                "FpWindow": {"interval_seconds": 1},
                "RdWindow": {"interval_seconds": 1},
                "RpWindow": {"interval_seconds": 1},
                "ChargePortDoorOpen": {"interval_seconds": 1},
                "DoorState": {"interval_seconds": 1},
            }
        },
    }

    entry = await setup_platform(hass, [Platform.COVER])
    vehicle = entry.runtime_data.vehicles[0]
    assert vehicle.stream_vehicle is not None

    vehicle.stream_vehicle.handle_message(
        {
            "data": [
                {"key": "FdWindow", "value": {"windowStateValue": "WindowStateOpened"}},
                {"key": "ChargePortDoorOpen", "value": {"booleanValue": True}},
                {
                    "key": "DoorState",
                    "value": {"doorValue": {"TrunkFront": True, "TrunkRear": False}},
                },
            ]
        }
    )
    await hass.async_block_till_done()

    assert hass.states.get("cover.test_vent_windows").state == CoverState.OPEN
    assert hass.states.get("cover.test_charge_port_door").state == CoverState.OPEN
    assert hass.states.get("cover.test_frunk").state == CoverState.OPEN
    assert hass.states.get("cover.test_trunk").state == CoverState.CLOSED


async def test_trunk_during_stream_outage(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_fleet_telemetry_config: AsyncMock,
    mock_get_state: AsyncMock,
) -> None:
    """An open request must not toggle a trunk opened during an outage."""
    mock_fleet_telemetry_config.return_value = {
        "synced": True,
        "config": {"fields": {"DoorState": {"interval_seconds": 1}}},
    }
    entry = await setup_platform(hass, [Platform.COVER])
    stream = entry.runtime_data.vehicles[0].stream_vehicle
    assert stream is not None
    set_stream_connected(stream, True)
    await hass.async_block_till_done(wait_background_tasks=True)
    set_stream_connected(stream, False)
    snapshot = deepcopy(TEST_VEHICLE_STATE_ONLINE)
    snapshot["vehicle_state"]["rt"] = 1
    snapshot["vehicle_state"]["timestamp"] += 10000
    mock_get_state.return_value = snapshot
    freezer.tick(timedelta(seconds=STREAM_DISCONNECT_GRACE_PERIOD))
    async_fire_time_changed(hass)
    await hass.async_block_till_done(wait_background_tasks=True)
    entity_id = "cover.test_trunk"
    assert hass.states.get(entity_id).state == CoverState.OPEN
    with patch("homeassistant.components.tessie.cover.open_close_rear_trunk") as toggle:
        await hass.services.async_call(
            COVER_DOMAIN,
            CoverService.OPEN,
            {TargetKey.ENTITY_ID: entity_id},
            blocking=True,
        )
        toggle.assert_not_called()

    set_stream_connected(stream, True)
    await hass.async_block_till_done(wait_background_tasks=True)
    stream.handle_message(
        {"data": [{"key": "DoorState", "value": {"doorValue": {"TrunkFront": True}}}]}
    )
    assert hass.states.get(entity_id).state == CoverState.OPEN
    stream.handle_message(
        {"data": [{"key": "DoorState", "value": {"doorValue": {"TrunkRear": False}}}]}
    )
    assert hass.states.get(entity_id).state == CoverState.CLOSED


async def test_partial_window_poll(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_fleet_telemetry_config: AsyncMock,
    mock_get_state: AsyncMock,
) -> None:
    """A missing window reading alone does not imply an open window."""
    mock_fleet_telemetry_config.return_value = {
        "synced": True,
        "config": {"fields": {"FdWindow": {"interval_seconds": 1}}},
    }
    await setup_platform(hass, [Platform.COVER])
    snapshot = deepcopy(TEST_VEHICLE_STATE_ONLINE)
    snapshot["vehicle_state"].pop("fd_window")
    snapshot["vehicle_state"]["timestamp"] += 10000
    mock_get_state.return_value = snapshot
    freezer.tick(STREAM_DISCONNECT_GRACE_PERIOD)
    async_fire_time_changed(hass)
    await hass.async_block_till_done(wait_background_tasks=True)
    assert hass.states.get("cover.test_vent_windows").state == STATE_UNKNOWN
