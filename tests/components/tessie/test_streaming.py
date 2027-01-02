"""Tests for Tessie Fleet Telemetry streaming on device tracker entities."""

import asyncio
from copy import deepcopy
from datetime import UTC, datetime, timedelta
import logging
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

from freezegun.api import FrozenDateTimeFactory
import pytest
from pytest_homeassistant.common import MockConfigEntry, async_fire_time_changed
from tesla_fleet_api.exceptions import (
    Forbidden,
    InvalidToken,
    NotFound,
    TeslaFleetError,
)
from tesla_fleet_api.tessie import TessieStream, TessieStreamVehicle

from homeassistant.components.homeassistant import DOMAIN as HOMEASSISTANT_DOMAIN
from homeassistant.config_entries import SOURCE_REAUTH
from homeassistant.const import (
    EVENT_HOMEASSISTANT_STOP,
    STATE_NOT_HOME,
    STATE_OFF,
    STATE_ON,
    STATE_UNAVAILABLE,
    STATE_UNKNOWN,
    Platform,
)
from homeassistant.core import HomeAssistant
from homeassistant.helpers import entity_registry as er
from homeassistant.setup import async_setup_component

from .common import (
    TEST_STATE_OF_ALL_VEHICLES,
    TEST_VEHICLE_STATE_ONLINE,
    set_stream_connected,
    setup_platform,
)
from .streaming import (
    DISCONNECT_GRACE,
    POLL_INTERVAL,
    advance_clock,
    advance_without_state_read,
    assert_single_poll,
    assert_state,
    connect_stream,
    delayed_snapshot,
    reconnect_stream,
    registry_identities,
    request_manual_refresh,
    vehicle_stream,
)

LOCATION = "device_tracker.test_location"
ROUTE = "device_tracker.test_route"
SECOND_LOCATION = "device_tracker.second_car_location"
SECOND_ROUTE = "device_tracker.second_car_route"
TELEMETRY_CONFIG = {
    "synced": True,
    "key_paired": True,
    "config": {
        "fields": {
            "Location": {"interval_seconds": 30},
            "GpsHeading": {"interval_seconds": 60},
            "VehicleSpeed": {"interval_seconds": 30},
            "DestinationLocation": {"interval_seconds": 1},
        }
    },
}
BASE_TIME = datetime(2026, 12, 23, 1, tzinfo=UTC)
LIVE_TIME = BASE_TIME + timedelta(seconds=10)
LIVE_MS = int(LIVE_TIME.timestamp() * 1000)
VEHICLE_MS = TEST_VEHICLE_STATE_ONLINE["drive_state"]["timestamp"]
START_LAT = TEST_VEHICLE_STATE_ONLINE["drive_state"]["latitude"]
START_LON = TEST_VEHICLE_STATE_ONLINE["drive_state"]["longitude"]
START_ROUTE_LAT = TEST_VEHICLE_STATE_ONLINE["drive_state"]["active_route_latitude"]
START_ROUTE_LON = TEST_VEHICLE_STATE_ONLINE["drive_state"]["active_route_longitude"]
LAT = 37.5
LON = -122.1
ROUTE_LAT = 37.8
ROUTE_LON = -122.4
START_LOCATION = (START_LAT, START_LON)
START_DESTINATION = (START_ROUTE_LAT, START_ROUTE_LON)
NEW_LOCATION = (LAT, LON)
NEW_DESTINATION = (ROUTE_LAT, ROUTE_LON)

type Coordinates = tuple[float | None, float | None]


@pytest.fixture(autouse=True)
def tracker_telemetry(mock_fleet_telemetry_config: AsyncMock) -> None:
    """Configure device tracker telemetry by default."""
    mock_fleet_telemetry_config.return_value = TELEMETRY_CONFIG


@pytest.fixture
async def tracker_entry(hass: HomeAssistant) -> MockConfigEntry:
    """Set up the device tracker platform with telemetry enabled."""
    return await setup_platform(hass, [Platform.DEVICE_TRACKER])


@pytest.fixture(name="stream")
def tracker_stream(tracker_entry: MockConfigEntry) -> TessieStreamVehicle:
    """Return the vehicle stream for tracker tests."""
    return vehicle_stream(tracker_entry)


async def setup_with_polling(hass: HomeAssistant) -> TessieStreamVehicle:
    """Keep the coordinator polling alongside streamed trackers."""
    return vehicle_stream(
        await setup_platform(hass, [Platform.DEVICE_TRACKER, Platform.BINARY_SENSOR])
    )


async def setup_manual_streaming(hass: HomeAssistant) -> TessieStreamVehicle:
    """Set up streaming trackers with manual refresh support."""
    await async_setup_component(hass, HOMEASSISTANT_DOMAIN, {})
    return vehicle_stream(await setup_platform(hass, [Platform.DEVICE_TRACKER]))


def started_stream(mock_start: MagicMock) -> TessieStream:
    """Return the stream passed to TessieStream.start."""
    stream = mock_start.call_args.args[0]
    assert isinstance(stream, TessieStream)
    return stream


def make_snapshot(
    *,
    location: Coordinates = START_LOCATION,
    route: Coordinates = START_DESTINATION,
    is_user_present: bool = False,
    vehicle_ts: int | None = VEHICLE_MS,
) -> dict[str, Any]:
    """Build a cached /state response with tracker coordinates and timestamp."""
    snapshot = deepcopy(TEST_VEHICLE_STATE_ONLINE)
    snapshot["vehicle_state"].update(is_user_present=is_user_present)
    snapshot["drive_state"].update(
        latitude=location[0],
        longitude=location[1],
        active_route_latitude=route[0],
        active_route_longitude=route[1],
        timestamp=vehicle_ts,
    )
    return snapshot


def emit_frame(
    stream: TessieStreamVehicle,
    *,
    location: Coordinates = NEW_LOCATION,
    route: Coordinates | None = None,
    motion: tuple[float | None, float | None] | None = None,
    created_at: datetime | None = None,
    is_resend: bool = False,
) -> None:
    """Send a Fleet Telemetry frame to a streaming vehicle."""
    data: list[dict[str, object]] = []
    for key, coordinates in (("Location", location), ("DestinationLocation", route)):
        if coordinates is not None:
            lat, lon = coordinates
            point = {"latitude": lat, "longitude": lon}
            data.append({"key": key, "value": {"locationValue": point}})
    if motion is not None:
        for key, value in zip(("GpsHeading", "VehicleSpeed"), motion, strict=True):
            reading = {"invalid": True} if value is None else {"doubleValue": value}
            data.append({"key": key, "value": reading})
    frame: dict[str, object] = {"data": data}
    if created_at is not None:
        frame["createdAt"] = created_at.isoformat().replace("+00:00", "Z")
    if is_resend:
        frame["isResend"] = True
    stream.handle_message(frame)


def assert_location(
    hass: HomeAssistant,
    latitude: float | None,
    longitude: float | None,
    entity_id: str = LOCATION,
) -> None:
    """Assert a tracker reports the expected coordinates."""
    state = hass.states.get(entity_id)
    assert state is not None
    assert state.state == STATE_NOT_HOME
    assert (state.attributes.get("latitude"), state.attributes.get("longitude")) == (
        latitude,
        longitude,
    )


def assert_locations(
    hass: HomeAssistant,
    *,
    location: Coordinates,
    route: Coordinates,
) -> None:
    """Verify each tracker independently after a shared update."""
    assert_location(hass, *location, LOCATION)
    assert_location(hass, *route, ROUTE)


async def disconnect_after_live_update(
    hass: HomeAssistant,
    stream: TessieStreamVehicle,
    freezer: FrozenDateTimeFactory,
    live: datetime,
) -> None:
    """Lose the stream long enough that the last location becomes unavailable."""
    await connect_stream(hass, stream)
    emit_frame(stream, created_at=live)
    await hass.async_block_till_done()
    assert_location(hass, LAT, LON)
    set_stream_connected(stream, False)
    await advance_clock(hass, freezer, DISCONNECT_GRACE, wait_background_tasks=False)
    assert_state(hass, LOCATION, STATE_UNAVAILABLE)


async def test_streaming_device_tracker(
    hass: HomeAssistant, stream: TessieStreamVehicle
) -> None:
    """Update coordinates and round heading and speed from one frame."""
    emit_frame(stream, route=NEW_DESTINATION, motion=(180.6, 65.6))
    await hass.async_block_till_done()

    assert_locations(hass, location=NEW_LOCATION, route=NEW_DESTINATION)
    location = hass.states.get(LOCATION)
    assert location is not None
    assert location.attributes["heading"] == 181
    assert location.attributes["speed"] == 66


@pytest.mark.parametrize(
    "error", [TeslaFleetError(), TimeoutError(), ValueError("bad json")]
)
async def test_streaming_fallback_on_config_error(
    hass: HomeAssistant,
    mock_fleet_telemetry_config: AsyncMock,
    mock_tessie_stream_start: MagicMock,
    caplog: pytest.LogCaptureFixture,
    error: Exception,
) -> None:
    """Test fallback to polling when fleet_telemetry_config fails."""
    mock_fleet_telemetry_config.side_effect = error

    with caplog.at_level(logging.WARNING):
        await setup_platform(hass, [Platform.DEVICE_TRACKER])

    mock_tessie_stream_start.assert_not_called()
    assert_location(hass, START_LAT, START_LON)
    assert "Could not fetch Fleet Telemetry config" in caplog.text


async def test_streaming_error_reauth_handling(
    hass: HomeAssistant,
    mock_tessie_stream_start: MagicMock,
    tracker_entry: MockConfigEntry,
) -> None:
    """Test reauth triggers on InvalidToken stream errors."""
    stream = started_stream(mock_tessie_stream_start)
    assert stream.on_auth_error is not None

    stream.on_auth_error(InvalidToken())
    await hass.async_block_till_done()

    flows = hass.config_entries.flow.async_progress()
    assert len(flows) == 1
    assert flows[0]["context"]["source"] == SOURCE_REAUTH
    assert flows[0]["context"]["entry_id"] == tracker_entry.entry_id


@pytest.mark.parametrize("error", [NotFound(), Forbidden()])
async def test_streaming_non_token_error(
    hass: HomeAssistant,
    mock_tessie_stream_start: MagicMock,
    caplog: pytest.LogCaptureFixture,
    stream: TessieStreamVehicle,
    error: TeslaFleetError,
) -> None:
    """Test non-token errors do not trigger reauth or log output."""
    api_stream = started_stream(mock_tessie_stream_start)
    assert api_stream.on_auth_error is not None

    caplog.clear()
    with caplog.at_level(logging.INFO, logger="homeassistant.components.tessie"):
        api_stream.on_auth_error(error)
        await hass.async_block_till_done()

    assert hass.config_entries.flow.async_progress() == []
    assert not caplog.records


async def test_streaming_closes_on_homeassistant_stop(
    hass: HomeAssistant,
    mock_tessie_stream_start: MagicMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test the stream closes when Home Assistant stops."""
    api_stream = started_stream(mock_tessie_stream_start)

    with patch.object(api_stream, "async_close", new_callable=AsyncMock) as mock_close:
        hass.bus.async_fire(EVENT_HOMEASSISTANT_STOP)
        await hass.async_block_till_done()
        mock_close.assert_awaited_once()


async def test_streaming_availability_grace_period(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    caplog: pytest.LogCaptureFixture,
    stream: TessieStreamVehicle,
) -> None:
    """Test streaming entities tolerate brief disconnects, log prolonged outages, and wait for fresh state."""
    await connect_stream(hass, stream)
    set_stream_connected(stream, False)
    await advance_clock(
        hass, freezer, DISCONNECT_GRACE - POLL_INTERVAL, wait_background_tasks=False
    )
    assert_location(hass, START_LAT, START_LON)

    set_stream_connected(stream, True)
    await advance_clock(hass, freezer, DISCONNECT_GRACE)
    assert_location(hass, START_LAT, START_LON)

    with caplog.at_level(logging.INFO):
        mock_get_state.side_effect = TeslaFleetError
        set_stream_connected(stream, False)
        await advance_clock(
            hass, freezer, DISCONNECT_GRACE, wait_background_tasks=False
        )
        assert_state(hass, LOCATION, STATE_UNAVAILABLE)
        assert caplog.text.count("is unavailable") == 1

        fresh_state = make_snapshot(
            location=NEW_LOCATION, vehicle_ts=VEHICLE_MS + 1_000
        )
        async with delayed_snapshot(hass, stream, mock_get_state, fresh_state):
            assert caplog.text.count("is back online") == 1
            assert_state(hass, LOCATION, STATE_UNAVAILABLE)

            emit_frame(
                stream,
                created_at=datetime.fromtimestamp(VEHICLE_MS / 1000, UTC),
                is_resend=True,
                location=START_LOCATION,
            )
            assert_state(hass, LOCATION, STATE_UNAVAILABLE)
        assert_location(hass, LAT, LON)


async def test_streaming_rehydrates_on_connect_and_respects_fresher_stream(
    hass: HomeAssistant,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test /state rehydration on connect and that fresher live frames are not overwritten."""
    assert_location(hass, START_LAT, START_LON)

    mock_get_state.return_value = make_snapshot(location=NEW_LOCATION)
    await connect_stream(hass, stream)
    assert_location(hass, LAT, LON)

    set_stream_connected(stream, False)
    stale_state = make_snapshot(location=START_LOCATION, vehicle_ts=LIVE_MS - 5_000)
    async with delayed_snapshot(hass, stream, mock_get_state, stale_state):
        emit_frame(stream, created_at=LIVE_TIME)
        await hass.async_block_till_done()
        assert_location(hass, LAT, LON)
    assert_location(hass, LAT, LON)


@pytest.mark.parametrize(
    "snapshot_timestamp",
    [
        pytest.param(LIVE_MS - 5_000, id="older"),
        pytest.param(None, id="undated"),
    ],
)
async def test_streaming_rehydrate_rejects_stale_cached_snapshot(
    snapshot_timestamp: int | None,
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test stale cached /state is rejected and retried on the next fresh coordinator poll."""
    emit_frame(stream, created_at=LIVE_TIME)
    await hass.async_block_till_done()
    assert_location(hass, LAT, LON)

    freezer.tick(timedelta(seconds=1))
    mock_get_state.return_value = make_snapshot(vehicle_ts=snapshot_timestamp)

    await connect_stream(hass, stream)
    assert_location(hass, LAT, LON)

    mock_get_state.return_value = make_snapshot(vehicle_ts=LIVE_MS + 5_000)
    await advance_clock(hass, freezer)
    assert_location(hass, START_LAT, START_LON)


async def test_streaming_orders_frames_by_created_at_metadata(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test delayed/resent frames with older createdAt do not overwrite newer state."""
    emit_frame(stream, created_at=LIVE_TIME)
    await hass.async_block_till_done()
    assert_location(hass, LAT, LON)

    emit_frame(
        stream,
        created_at=BASE_TIME + timedelta(seconds=5),
        is_resend=True,
        location=START_LOCATION,
    )
    await hass.async_block_till_done()
    assert_location(hass, LAT, LON)

    freezer.tick(timedelta(seconds=1))
    mock_get_state.return_value = make_snapshot(vehicle_ts=LIVE_MS + 5_000)
    await connect_stream(hass, stream)
    assert_location(hass, START_LAT, START_LON)

    await reconnect_stream(hass, stream)
    assert_location(hass, START_LAT, START_LON)

    await advance_without_state_read(hass, freezer, mock_get_state)

    mock_get_state.return_value = make_snapshot(
        location=NEW_LOCATION, vehicle_ts=LIVE_MS + 2_000
    )
    await reconnect_stream(hass, stream)
    assert_location(hass, START_LAT, START_LON)

    mock_get_state.return_value = {"state": "asleep"}
    await reconnect_stream(hass, stream)
    assert_location(hass, START_LAT, START_LON)

    mock_get_state.return_value = make_snapshot(
        location=NEW_LOCATION, vehicle_ts=LIVE_MS + 10_000
    )
    await advance_clock(hass, freezer)
    assert_location(hass, LAT, LON)

    await advance_without_state_read(hass, freezer, mock_get_state)


@pytest.mark.parametrize(
    "config",
    [
        pytest.param({"synced": True, "config": None}, id="null-config"),
        pytest.param(
            {
                "synced": True,
                "key_paired": True,
                "config": {"fields": {"WheelType": {"interval_seconds": 600}}},
            },
            id="unsupported-field",
        ),
        pytest.param({**TELEMETRY_CONFIG, "key_paired": False}, id="unpaired-key"),
    ],
)
async def test_streaming_fallback_on_unsupported_config(
    hass: HomeAssistant,
    mock_fleet_telemetry_config: AsyncMock,
    mock_tessie_stream_start: MagicMock,
    config: dict[str, Any],
) -> None:
    """Keep polling when the vehicle has no usable telemetry configuration."""
    mock_fleet_telemetry_config.return_value = config
    await setup_platform(hass, [Platform.DEVICE_TRACKER])
    mock_tessie_stream_start.assert_not_called()
    assert_location(hass, START_LAT, START_LON)


async def test_streaming_rehydrate_retries_after_transient_state_failure(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test failed connect rehydration completes on the next successful coordinator poll."""
    mock_get_state.side_effect = TeslaFleetError()
    await connect_stream(hass, stream)
    assert_location(hass, START_LAT, START_LON)

    mock_get_state.side_effect = None
    mock_get_state.return_value = make_snapshot(location=NEW_LOCATION)
    await advance_clock(hass, freezer)
    assert_location(hass, LAT, LON)


async def test_streaming_disconnect_does_not_cancel_shared_coordinator_refresh(
    hass: HomeAssistant,
    mock_get_state: AsyncMock,
) -> None:
    """Test disconnecting mid-rehydrate lets the shared refresh finish and discards stale result."""
    stream = await setup_with_polling(hass)
    user_present = "binary_sensor.test_user_present"
    assert_state(hass, user_present, STATE_OFF)
    fresh_state = make_snapshot(location=NEW_LOCATION, is_user_present=True)
    async with delayed_snapshot(hass, stream, mock_get_state, fresh_state):
        set_stream_connected(stream, False)

    assert_state(hass, user_present, STATE_ON)
    assert_location(hass, START_LAT, START_LON)


async def test_streaming_polling_on_initial_connection_failure(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test trackers share the vehicle poll when the stream never connects."""
    assert not stream.connected
    mock_get_state.return_value = make_snapshot(
        location=NEW_LOCATION, route=NEW_DESTINATION
    )

    await advance_clock(hass, freezer)
    mock_get_state.assert_awaited_once_with(use_cache=True)
    assert_location(hass, START_LAT, START_LON)

    await advance_clock(hass, freezer, DISCONNECT_GRACE - POLL_INTERVAL)
    assert_locations(hass, location=NEW_LOCATION, route=NEW_DESTINATION)

    mock_get_state.side_effect = [TeslaFleetError()]
    await assert_single_poll(hass, freezer, mock_get_state)
    assert_state(hass, LOCATION, STATE_UNAVAILABLE)
    assert_state(hass, ROUTE, STATE_UNAVAILABLE)

    mock_get_state.side_effect = [TEST_VEHICLE_STATE_ONLINE]
    await assert_single_poll(hass, freezer, mock_get_state)
    assert_locations(hass, location=START_LOCATION, route=START_DESTINATION)


async def test_streaming_manual_refresh(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
) -> None:
    """Test manual updates request cached state and respect newer live values."""
    stream = await setup_manual_streaming(hass)
    await connect_stream(hass, stream)

    mock_get_state.return_value = make_snapshot(
        location=NEW_LOCATION, route=NEW_DESTINATION
    )
    mock_get_state.reset_mock()
    await request_manual_refresh(hass, LOCATION)
    mock_get_state.assert_awaited_once_with(use_cache=True)
    assert_location(hass, LAT, LON)

    await request_manual_refresh(hass, ROUTE)
    await request_manual_refresh(hass, LOCATION)
    mock_get_state.assert_awaited_once_with(use_cache=True)

    emit_frame(stream, created_at=LIVE_TIME, location=START_LOCATION)
    await assert_single_poll(hass, freezer, mock_get_state)
    assert_locations(hass, location=START_LOCATION, route=NEW_DESTINATION)


async def test_streaming_coalesces_flapping_reconnect_refreshes(
    hass: HomeAssistant,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test rapid reconnect flapping coalesces to at most one follow-up /state refresh."""
    mock_get_state.reset_mock()
    async with delayed_snapshot(hass, stream, mock_get_state, make_snapshot()):
        mock_get_state.side_effect = None
        mock_get_state.return_value = make_snapshot(location=NEW_LOCATION)

        for _ in range(4):
            set_stream_connected(stream, False)
            set_stream_connected(stream, True)

    assert mock_get_state.await_count == 2
    assert_location(hass, LAT, LON)


async def test_streaming_rehydrate_rejects_snapshot_older_than_startup_state(
    hass: HomeAssistant,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test first connect /state older than startup snapshot does not overwrite startup state."""
    assert_location(hass, START_LAT, START_LON)
    mock_get_state.return_value = make_snapshot(
        location=NEW_LOCATION, vehicle_ts=VEHICLE_MS - 1_000
    )

    mock_get_state.reset_mock()
    await connect_stream(hass, stream)
    mock_get_state.assert_awaited_once()
    assert_location(hass, START_LAT, START_LON)


async def test_streaming_restores_availability_on_equal_timestamp_reconnect(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test prolonged outage followed by equal-timestamp /state restores availability."""
    await disconnect_after_live_update(hass, stream, freezer, LIVE_TIME)

    mock_get_state.return_value = make_snapshot(
        location=NEW_LOCATION, vehicle_ts=LIVE_MS
    )
    await connect_stream(hass, stream)
    assert_location(hass, LAT, LON)

    await advance_without_state_read(hass, freezer, mock_get_state)


@pytest.mark.parametrize("created_at", [LIVE_TIME, None])
async def test_streaming_newer_reconnect_snapshot_beats_resent_frame(
    created_at: datetime | None,
    hass: HomeAssistant,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test a resent frame after reconnect does not suppress a newer /state snapshot."""
    newer_state = make_snapshot(location=NEW_LOCATION, vehicle_ts=LIVE_MS + 5_000)
    async with delayed_snapshot(hass, stream, mock_get_state, newer_state):
        emit_frame(
            stream, created_at=created_at, is_resend=True, location=START_LOCATION
        )
        await hass.async_block_till_done()
        assert_location(hass, START_LAT, START_LON)
    assert_location(hass, LAT, LON)


async def test_streaming_invalid_frame_does_not_suppress_rehydrate(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test an invalid (None) frame does not complete pending reconnect rehydration."""
    mock_get_state.side_effect = TeslaFleetError()
    await advance_clock(hass, freezer, DISCONNECT_GRACE)
    assert_state(hass, LOCATION, STATE_UNAVAILABLE)

    await connect_stream(hass, stream)

    emit_frame(stream, created_at=LIVE_TIME, location=(None, None), motion=(None, None))
    await hass.async_block_till_done()
    assert_state(hass, LOCATION, STATE_UNKNOWN)

    mock_get_state.side_effect = None
    mock_get_state.return_value = make_snapshot(
        location=NEW_LOCATION, vehicle_ts=LIVE_MS + 5_000
    )
    await advance_clock(hass, freezer)
    assert_location(hass, LAT, LON)


async def test_streaming_partial_snapshots_complete_per_listener(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test alternating partial snapshots complete each streaming entity independently."""
    route_only = make_snapshot(route=NEW_DESTINATION)
    route_only["drive_state"].pop("latitude")
    route_only["drive_state"].pop("longitude")
    mock_get_state.return_value = route_only

    await connect_stream(hass, stream)
    assert_location(hass, START_LAT, START_LON)
    assert_location(hass, ROUTE_LAT, ROUTE_LON, ROUTE)

    location_only = make_snapshot(location=NEW_LOCATION)
    location_only["drive_state"].pop("active_route_latitude")
    location_only["drive_state"].pop("active_route_longitude")
    mock_get_state.return_value = location_only

    await advance_clock(hass, freezer)
    assert_location(hass, LAT, LON)
    assert_location(hass, ROUTE_LAT, ROUTE_LON, ROUTE)

    await advance_without_state_read(hass, freezer, mock_get_state)


async def test_streaming_unload_closes_stream_and_cancels_rehydrate(
    hass: HomeAssistant,
    mock_tessie_stream_start: MagicMock,
    mock_get_state: AsyncMock,
    tracker_entry: MockConfigEntry,
) -> None:
    """Test unloading cancels an in-flight rehydrate task and closes the stream."""
    stream = started_stream(mock_tessie_stream_start)
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def _blocked_state(*, use_cache: bool) -> dict[str, Any]:
        started.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            cancelled.set()
            raise
        return TEST_VEHICLE_STATE_ONLINE

    mock_get_state.side_effect = _blocked_state
    set_stream_connected(vehicle_stream(tracker_entry), True)
    await started.wait()

    stream.async_close.reset_mock()
    with patch("homeassistant.components.tessie.PLATFORMS", [Platform.DEVICE_TRACKER]):
        assert await hass.config_entries.async_unload(tracker_entry.entry_id)

    stream.async_close.assert_awaited_once()
    assert cancelled.is_set()


async def test_streaming_multi_vin_mixed_streaming_and_polling(
    hass: HomeAssistant,
    mock_get_state_of_all_vehicles: AsyncMock,
    mock_fleet_telemetry_config: AsyncMock,
    mock_tessie_stream_start: MagicMock,
) -> None:
    """Test one streaming vehicle and one polling vehicle coexist cleanly."""
    two_vehicles = deepcopy(TEST_STATE_OF_ALL_VEHICLES)
    second = deepcopy(two_vehicles["results"][0])
    second["vin"] = "5YJ3E1EA1JF000002"
    second["last_state"]["display_name"] = "Second Car"
    two_vehicles["results"].append(second)
    mock_get_state_of_all_vehicles.return_value = two_vehicles
    mock_fleet_telemetry_config.side_effect = [
        TELEMETRY_CONFIG,
        {"synced": False},
    ]

    entry = await setup_platform(hass, [Platform.DEVICE_TRACKER])
    mock_tessie_stream_start.assert_called_once()

    first_vehicle, second_vehicle = entry.runtime_data.vehicles
    stream = first_vehicle.stream_vehicle
    assert stream is not None
    assert second_vehicle.stream_vehicle is None
    assert_location(hass, START_LAT, START_LON)
    assert_location(hass, START_LAT, START_LON, SECOND_LOCATION)

    emit_frame(stream, created_at=LIVE_TIME)
    await hass.async_block_till_done()
    assert_location(hass, LAT, LON)
    assert_location(hass, START_LAT, START_LON, SECOND_LOCATION)


@pytest.mark.parametrize(
    ("field", "streamed", "polled", "live", "initial"),
    [
        ("Location", LOCATION, ROUTE, NEW_LOCATION, START_DESTINATION),
        ("DestinationLocation", ROUTE, LOCATION, NEW_DESTINATION, START_LOCATION),
    ],
)
async def test_streaming_one_field_keeps_other_tracker_polling(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_fleet_telemetry_config: AsyncMock,
    mock_get_state: AsyncMock,
    field: str,
    streamed: str,
    polled: str,
    live: tuple[float, float],
    initial: tuple[float, float],
) -> None:
    """Test a vehicle can use streaming for just one of its trackers."""
    mock_fleet_telemetry_config.return_value = {
        "synced": True,
        "config": {"fields": {field: {"interval_seconds": 1}}},
    }
    stream = vehicle_stream(await setup_platform(hass, [Platform.DEVICE_TRACKER]))
    await connect_stream(hass, stream)

    emit_frame(
        stream, created_at=LIVE_TIME, location=NEW_LOCATION, route=NEW_DESTINATION
    )
    assert_location(hass, *live, streamed)
    assert_location(hass, *initial, polled)

    mock_get_state.side_effect = [
        make_snapshot(location=NEW_LOCATION, route=NEW_DESTINATION),
        TEST_VEHICLE_STATE_ONLINE,
    ]
    await advance_clock(hass, freezer)
    assert_locations(hass, location=NEW_LOCATION, route=NEW_DESTINATION)

    await advance_clock(hass, freezer)
    assert_location(hass, *live, streamed)
    assert_location(hass, *initial, polled)


async def test_streaming_preserves_entity_registry_identity_across_reload(
    hass: HomeAssistant,
    entity_registry: er.EntityRegistry,
    mock_fleet_telemetry_config: AsyncMock,
) -> None:
    """Test switching to streaming and back preserves existing tracker entities."""
    mock_fleet_telemetry_config.return_value = {"synced": False}
    entry = await setup_platform(hass, [Platform.DEVICE_TRACKER])

    polling_entries = registry_identities(entity_registry, entry.entry_id)
    assert entry.runtime_data.vehicles[0].stream_vehicle is None

    mock_fleet_telemetry_config.return_value = TELEMETRY_CONFIG
    with patch("homeassistant.components.tessie.PLATFORMS", [Platform.DEVICE_TRACKER]):
        assert await hass.config_entries.async_reload(entry.entry_id)
        await hass.async_block_till_done()

    streaming_entries = registry_identities(entity_registry, entry.entry_id)
    assert entry.runtime_data.vehicles[0].stream_vehicle is not None
    assert streaming_entries == polling_entries

    mock_fleet_telemetry_config.side_effect = TimeoutError()
    with patch("homeassistant.components.tessie.PLATFORMS", [Platform.DEVICE_TRACKER]):
        assert await hass.config_entries.async_reload(entry.entry_id)
        await hass.async_block_till_done()

    assert entry.runtime_data.vehicles[0].stream_vehicle is None
    assert registry_identities(entity_registry, entry.entry_id) == polling_entries


async def test_streaming_timestampless_live_frame_survives_cached_reconnect(
    hass: HomeAssistant,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test a timestamp-less live update after connect is not overwritten by cached /state."""
    emit_frame(stream, created_at=LIVE_TIME)
    await hass.async_block_till_done()
    assert_location(hass, LAT, LON)

    cached_state = make_snapshot(location=START_LOCATION, vehicle_ts=LIVE_MS + 1_000)
    async with delayed_snapshot(hass, stream, mock_get_state, cached_state):
        emit_frame(stream, location=START_LOCATION)
        await hass.async_block_till_done()
        assert_location(hass, START_LAT, START_LON)
    assert_location(hass, START_LAT, START_LON)


async def test_streaming_invalid_frame_recovers_on_equal_timestamp_snapshot(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test an equal-timestamp /state snapshot restores state after an invalid frame."""
    emit_frame(stream, created_at=BASE_TIME)
    emit_frame(stream, created_at=LIVE_TIME, location=(None, None))
    await hass.async_block_till_done()
    assert_state(hass, LOCATION, STATE_UNKNOWN)

    emit_frame(stream, created_at=LIVE_TIME - timedelta(seconds=1))
    assert_state(hass, LOCATION, STATE_UNKNOWN)

    same_ts_state = make_snapshot(location=NEW_LOCATION, vehicle_ts=LIVE_MS)
    mock_get_state.return_value = same_ts_state

    await connect_stream(hass, stream)
    assert_location(hass, LAT, LON)

    set_stream_connected(stream, False)
    partial = deepcopy(same_ts_state)
    partial["drive_state"].pop("latitude")
    mock_get_state.return_value = partial
    await advance_clock(hass, freezer, DISCONNECT_GRACE)
    assert_state(hass, LOCATION, STATE_UNKNOWN)

    mock_get_state.return_value = same_ts_state
    await connect_stream(hass, stream)
    assert_location(hass, LAT, LON)

    await advance_without_state_read(hass, freezer, mock_get_state)


async def test_streaming_rejected_stale_snapshot_keeps_unavailable(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test a rejected older /state snapshot after prolonged outage keeps entity unavailable."""
    live = BASE_TIME + timedelta(seconds=100)
    await disconnect_after_live_update(hass, stream, freezer, live)

    mock_get_state.return_value = make_snapshot(
        location=START_LOCATION, vehicle_ts=int(live.timestamp() * 1000) - 5_000
    )
    await connect_stream(hass, stream)
    assert_state(hass, LOCATION, STATE_UNAVAILABLE)


async def test_streaming_live_telemetry_clears_retry_during_persistent_rest_outage(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test valid live telemetry stops reconnect retries even while REST keeps failing."""
    mock_get_state.side_effect = TeslaFleetError
    await connect_stream(hass, stream)

    await advance_clock(hass, freezer)

    emit_frame(
        stream,
        created_at=datetime(2026, 12, 23, 2, 0, 0, tzinfo=UTC),
        location=NEW_LOCATION,
        motion=(180, 0),
        route=NEW_DESTINATION,
    )
    await hass.async_block_till_done()
    assert_locations(hass, location=NEW_LOCATION, route=NEW_DESTINATION)

    await advance_without_state_read(hass, freezer, mock_get_state)


@pytest.mark.parametrize(
    ("offset", "error", "expected"),
    [
        pytest.param(1, None, NEW_LOCATION, id="newer-snapshot"),
        pytest.param(-1, None, START_LOCATION, id="older-snapshot"),
        pytest.param(0, TeslaFleetError(), START_LOCATION, id="failed-retry"),
        pytest.param(0, asyncio.CancelledError(), START_LOCATION, id="cancelled-read"),
    ],
)
async def test_streaming_live_update_during_retry(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
    offset: int,
    error: TeslaFleetError | asyncio.CancelledError | None,
    expected: tuple[float, float],
) -> None:
    """Test a retry already in flight can finish without keeping polling active."""
    mock_get_state.side_effect = TeslaFleetError()
    await connect_stream(hass, stream)

    snapshot = make_snapshot(
        location=NEW_LOCATION, route=NEW_DESTINATION, vehicle_ts=LIVE_MS + offset * 1000
    )
    response = AsyncMock(return_value=snapshot, side_effect=error)
    started = asyncio.Event()
    release = asyncio.Event()

    async def _retry(*, use_cache: bool) -> dict[str, Any]:
        started.set()
        await release.wait()
        return await response()

    mock_get_state.side_effect = _retry
    freezer.tick(POLL_INTERVAL)
    async_fire_time_changed(hass)
    await asyncio.wait_for(started.wait(), timeout=2)
    emit_frame(
        stream,
        created_at=LIVE_TIME,
        location=START_LOCATION,
        motion=(90, 10),
        route=NEW_DESTINATION,
    )
    assert_location(hass, START_LAT, START_LON)

    release.set()
    await hass.async_block_till_done(wait_background_tasks=True)
    assert_locations(hass, location=expected, route=NEW_DESTINATION)

    await advance_without_state_read(hass, freezer, mock_get_state)


async def partial_poll(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> dict[str, Any]:
    """Lose latitude on the first fallback poll after a live update."""
    snapshot = make_snapshot(location=NEW_LOCATION, vehicle_ts=LIVE_MS)
    snapshot["drive_state"].pop("latitude")
    emit_frame(stream, created_at=LIVE_TIME)
    mock_get_state.return_value = snapshot
    await advance_clock(hass, freezer, DISCONNECT_GRACE)
    assert_state(hass, LOCATION, STATE_UNKNOWN)
    return snapshot


async def test_partial_poll_during_outage(
    hass: HomeAssistant,
    stream: TessieStreamVehicle,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
) -> None:
    """A missing field leaves only that tracker unknown during polling fallback."""
    snapshot = await partial_poll(hass, freezer, mock_get_state, stream)
    snapshot["drive_state"]["latitude"] = START_LAT
    await advance_clock(hass, freezer)
    assert_state(hass, LOCATION, STATE_UNKNOWN)

    snapshot["drive_state"]["latitude"] = LAT
    await advance_clock(hass, freezer)
    assert_location(hass, LAT, LON)

    snapshot["drive_state"]["latitude"] = START_LAT
    snapshot["drive_state"]["timestamp"] += 1000
    await advance_clock(hass, freezer)
    assert_location(hass, START_LAT, LON)


@pytest.mark.parametrize(
    ("offset", "latitude", "expected"),
    [
        pytest.param(0, LAT, NEW_LOCATION, id="matching"),
        pytest.param(1000, START_LAT, (START_LAT, LON), id="newer"),
    ],
)
async def test_reconnect_after_partial_poll(
    hass: HomeAssistant,
    stream: TessieStreamVehicle,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    offset: int,
    latitude: float,
    expected: tuple[float, float],
) -> None:
    """A conflicting reconnect snapshot must not end recovery for an unknown tracker."""
    snapshot = await partial_poll(hass, freezer, mock_get_state, stream)
    snapshot["drive_state"]["latitude"] = START_LAT
    mock_get_state.reset_mock()
    await connect_stream(hass, stream)
    mock_get_state.assert_awaited_once_with(use_cache=True)
    assert_state(hass, LOCATION, STATE_UNKNOWN)

    snapshot["drive_state"]["timestamp"] += offset
    snapshot["drive_state"]["latitude"] = latitude
    await assert_single_poll(hass, freezer, mock_get_state)
    assert_location(hass, *expected)

    await advance_without_state_read(hass, freezer, mock_get_state)


async def test_retry_stops_when_trackers_disabled(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    entity_registry: er.EntityRegistry,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Disabling the last tracker releases the retry even during persistent failures."""
    mock_get_state.side_effect = TeslaFleetError
    await connect_stream(hass, stream)
    mock_get_state.assert_awaited_once()
    entity_registry.async_update_entity(
        LOCATION, disabled_by=er.RegistryEntryDisabler.USER
    )
    entity_registry.async_update_entity(
        ROUTE, disabled_by=er.RegistryEntryDisabler.USER
    )
    await hass.async_block_till_done(wait_background_tasks=True)
    await advance_without_state_read(hass, freezer, mock_get_state)


async def test_manual_refresh_survives_live_recovery(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
) -> None:
    """Finishing reconnect recovery must not cancel a queued manual snapshot."""
    stream = await setup_manual_streaming(hass)
    mock_get_state.side_effect = TeslaFleetError
    await connect_stream(hass, stream)
    mock_get_state.reset_mock()
    await request_manual_refresh(hass, LOCATION)
    await request_manual_refresh(hass, LOCATION)
    mock_get_state.assert_awaited_once()

    live = datetime(2025, 1, 1, tzinfo=UTC)
    emit_frame(stream, created_at=live, location=NEW_LOCATION, route=NEW_DESTINATION)
    assert_location(hass, LAT, LON)

    snapshot = make_snapshot(
        location=NEW_LOCATION,
        route=NEW_DESTINATION,
        vehicle_ts=int(live.timestamp() * 1000) + 10_000,
    )
    mock_get_state.side_effect = None
    mock_get_state.return_value = snapshot
    await assert_single_poll(hass, freezer, mock_get_state)
    assert_locations(hass, location=NEW_LOCATION, route=NEW_DESTINATION)

    await advance_without_state_read(hass, freezer, mock_get_state)


@pytest.mark.parametrize(
    ("requesters", "expected_reads", "expected_route"),
    [
        pytest.param([LOCATION], 0, START_DESTINATION, id="last"),
        pytest.param([LOCATION, ROUTE], 1, NEW_DESTINATION, id="shared"),
    ],
)
async def test_manual_refresh_disabled_requester(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    entity_registry: er.EntityRegistry,
    mock_get_state: AsyncMock,
    requesters: list[str],
    expected_reads: int,
    expected_route: tuple[float, float],
) -> None:
    """Only remaining requesters should receive a queued manual refresh."""
    stream = await setup_manual_streaming(hass)
    await connect_stream(hass, stream)
    mock_get_state.reset_mock()
    for entity_id in (LOCATION, *requesters):
        await request_manual_refresh(hass, entity_id)
    mock_get_state.assert_awaited_once()
    entity_registry.async_update_entity(
        LOCATION, disabled_by=er.RegistryEntryDisabler.USER
    )
    await hass.async_block_till_done(wait_background_tasks=True)
    mock_get_state.return_value = make_snapshot(
        location=NEW_LOCATION, route=NEW_DESTINATION, vehicle_ts=VEHICLE_MS + 1_000
    )
    mock_get_state.reset_mock()
    await advance_clock(hass, freezer)
    assert mock_get_state.await_count == expected_reads
    assert_location(hass, *expected_route, ROUTE)


async def test_resend_after_undated_live_update(
    hass: HomeAssistant,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """A dated snapshot restores ordering after an undated live frame."""
    resend_time = LIVE_TIME + timedelta(seconds=2)
    emit_frame(stream)
    emit_frame(stream, created_at=resend_time, is_resend=True, location=START_LOCATION)
    assert_location(hass, LAT, LON)

    mock_get_state.return_value = make_snapshot(
        location=START_LOCATION, vehicle_ts=VEHICLE_MS + 1_000
    )
    await connect_stream(hass, stream)
    emit_frame(stream, created_at=resend_time, is_resend=True, location=START_LOCATION)
    assert_location(hass, START_LAT, START_LON)


async def test_manual_refresh_during_read(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
) -> None:
    """A request during reconnect needs a read started after the request."""
    stream = await setup_manual_streaming(hass)
    async with delayed_snapshot(
        hass, stream, mock_get_state, TEST_VEHICLE_STATE_ONLINE
    ):
        await request_manual_refresh(hass, LOCATION)
        mock_get_state.side_effect = None
        mock_get_state.return_value = make_snapshot(
            location=NEW_LOCATION, vehicle_ts=VEHICLE_MS + 1_000
        )
    await advance_clock(hass, freezer)
    assert mock_get_state.await_count == 2
    assert_location(hass, LAT, LON)


async def test_streaming_polling_during_outage(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
) -> None:
    """Test polling respects telemetry during an outage and stops on reconnect."""
    stream = await setup_with_polling(hass)
    await connect_stream(hass, stream)

    emit_frame(stream, created_at=LIVE_TIME)
    set_stream_connected(stream, False)
    snapshot = make_snapshot(
        location=(START_LAT, LON), route=NEW_DESTINATION, vehicle_ts=LIVE_MS - 1000
    )
    mock_get_state.return_value = snapshot

    await advance_clock(hass, freezer, DISCONNECT_GRACE)
    assert_location(hass, ROUTE_LAT, ROUTE_LON, ROUTE)
    assert_state(hass, LOCATION, STATE_UNAVAILABLE)

    snapshot["drive_state"]["timestamp"] += 1000
    await advance_clock(hass, freezer)
    assert_location(hass, LAT, LON)

    snapshot["drive_state"]["timestamp"] += 1000
    await advance_clock(hass, freezer)
    assert_location(hass, START_LAT, LON)

    await advance_clock(hass, freezer, DISCONNECT_GRACE * 2)
    assert_location(hass, START_LAT, LON)

    mock_get_state.return_value = snapshot
    await connect_stream(hass, stream)
    emit_frame(
        stream, created_at=LIVE_TIME + timedelta(seconds=2), location=NEW_LOCATION
    )
    assert_location(hass, LAT, LON)

    snapshot["drive_state"]["timestamp"] += 2000
    snapshot["drive_state"]["latitude"] = START_LAT
    await assert_single_poll(hass, freezer, mock_get_state)
    assert_location(hass, LAT, LON)
