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


async def test_streaming_device_tracker(
    hass: HomeAssistant,
    mock_fleet_telemetry_config: AsyncMock,
) -> None:
    """Test device tracker entities updated via Fleet Telemetry."""
    mock_fleet_telemetry_config.return_value = {
        "synced": True,
        "config": {
            "fields": {
                "Location": {"interval_seconds": 30},
                "GpsHeading": {"interval_seconds": 60},
                "VehicleSpeed": {"interval_seconds": 30},
                "DestinationLocation": {"interval_seconds": 1},
            }
        },
    }

    entry = await setup_platform(hass, [Platform.DEVICE_TRACKER])
    vehicle = entry.runtime_data.vehicles[0]
    assert vehicle.stream_vehicle is not None

    vehicle.stream_vehicle.handle_message(
        {
            "data": [
                {
                    "key": "Location",
                    "value": {"locationValue": {"latitude": 37.5, "longitude": -122.1}},
                },
                {"key": "GpsHeading", "value": {"doubleValue": 180.0}},
                {"key": "VehicleSpeed", "value": {"doubleValue": 65.0}},
                {
                    "key": "DestinationLocation",
                    "value": {"locationValue": {"latitude": 37.8, "longitude": -122.4}},
                },
            ]
        }
    )
    await hass.async_block_till_done()

    loc = hass.states.get("device_tracker.test_location")
    assert loc is not None
    assert loc.attributes["latitude"] == 37.5
    assert loc.attributes["longitude"] == -122.1
    assert loc.attributes["heading"] == 180.0
    assert loc.attributes["speed"] == 65.0

    route = hass.states.get("device_tracker.test_route")
    assert route is not None
    assert route.attributes["latitude"] == 37.8
    assert route.attributes["longitude"] == -122.4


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
