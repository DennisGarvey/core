"""Test the Tessie device tracker platform."""

from copy import deepcopy
from unittest.mock import AsyncMock

from pytest_homeassistant.common import async_capture_events
from syrupy.assertion import SnapshotAssertion

from homeassistant.const import EVENT_STATE_CHANGED, Platform
from homeassistant.core import HomeAssistant
from homeassistant.helpers import entity_registry as er

from .common import (
    TEST_VEHICLE_STATE_ONLINE,
    assert_entities,
    set_stream_connected,
    setup_platform,
)


async def test_device_tracker(
    hass: HomeAssistant, snapshot: SnapshotAssertion, entity_registry: er.EntityRegistry
) -> None:
    """Tests that the device tracker entities are correct."""

    entry = await setup_platform(hass, [Platform.DEVICE_TRACKER])

    assert_entities(hass, entry.entry_id, entity_registry, snapshot)


async def test_location_recovery(
    hass: HomeAssistant,
    mock_fleet_telemetry_config: AsyncMock,
    mock_get_state: AsyncMock,
) -> None:
    """Recovery must publish both coordinates from the same snapshot together."""
    mock_fleet_telemetry_config.return_value = {
        "synced": True,
        "config": {"fields": {"Location": {"interval_seconds": 30}}},
    }
    entry = await setup_platform(hass, [Platform.DEVICE_TRACKER])
    stream = entry.runtime_data.vehicles[0].stream_vehicle
    assert stream is not None
    set_stream_connected(stream, True)
    await hass.async_block_till_done(wait_background_tasks=True)
    set_stream_connected(stream, False)

    snapshot = deepcopy(TEST_VEHICLE_STATE_ONLINE)
    snapshot["drive_state"]["timestamp"] += 10000
    snapshot["drive_state"].update(latitude=37.5, longitude=-122.1)
    mock_get_state.return_value = snapshot
    changes = async_capture_events(hass, EVENT_STATE_CHANGED)
    set_stream_connected(stream, True)
    await hass.async_block_till_done(wait_background_tasks=True)
    locations = [
        event.data["new_state"].attributes
        for event in changes
        if event.data["entity_id"] == "device_tracker.test_location"
    ]
    assert [(attrs["latitude"], attrs["longitude"]) for attrs in locations] == [
        (37.5, -122.1)
    ]
