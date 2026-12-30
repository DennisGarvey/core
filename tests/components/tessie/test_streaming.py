"""Tests for Tessie Fleet Telemetry streaming setup and lock entities."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager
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

from homeassistant.components.homeassistant import (
    DOMAIN as HOMEASSISTANT_DOMAIN,
    HomeAssistantService,
)
from homeassistant.components.lock import DOMAIN as LOCK_DOMAIN, LockService, LockState
from homeassistant.components.tessie.const import STREAM_DISCONNECT_GRACE_PERIOD
from homeassistant.components.tessie.coordinator import TESSIE_SYNC_INTERVAL
from homeassistant.config_entries import SOURCE_REAUTH
from homeassistant.const import (
    EVENT_HOMEASSISTANT_STOP,
    STATE_OFF,
    STATE_ON,
    STATE_UNAVAILABLE,
    STATE_UNKNOWN,
    Platform,
    TargetKey,
)
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError
from homeassistant.helpers import entity_registry as er
from homeassistant.setup import async_setup_component

from .common import (
    TEST_STATE_OF_ALL_VEHICLES,
    TEST_VEHICLE_STATE_ONLINE,
    set_stream_connected,
    setup_platform,
)

DOOR_LOCK = "lock.test_lock"
CABLE_LOCK = "lock.test_charge_cable_lock"
LOCK_TELEMETRY_CONFIG = {
    "synced": True,
    "key_paired": True,
    "config": {
        "fields": {
            "Locked": {"interval_seconds": 1},
            "ChargePortLatch": {"interval_seconds": 1},
        }
    },
}
BASE_TIME = datetime(2026, 12, 23, 1, tzinfo=UTC)
LIVE_TIME = BASE_TIME + timedelta(seconds=10)
LIVE_MS = int(LIVE_TIME.timestamp() * 1000)
VEHICLE_MS = TEST_VEHICLE_STATE_ONLINE["vehicle_state"]["timestamp"]
CHARGE_MS = TEST_VEHICLE_STATE_ONLINE["charge_state"]["timestamp"]
POLL_INTERVAL = timedelta(seconds=TESSIE_SYNC_INTERVAL)
DISCONNECT_GRACE = timedelta(seconds=STREAM_DISCONNECT_GRACE_PERIOD)


@pytest.fixture(autouse=True)
def lock_telemetry(mock_fleet_telemetry_config: AsyncMock) -> None:
    """Configure lock telemetry by default."""
    mock_fleet_telemetry_config.return_value = LOCK_TELEMETRY_CONFIG


@pytest.fixture
def lock_commands() -> Iterator[dict[str, AsyncMock]]:
    """Mock successful vehicle lock commands."""
    commands = {
        method: AsyncMock(return_value={"result": True})
        for method in ("lock", "unlock", "open_charge_port")
    }
    with patch.multiple("tesla_fleet_api.tessie.Vehicle", **commands):
        yield commands


@pytest.fixture
async def lock_entry(hass: HomeAssistant) -> MockConfigEntry:
    """Set up the lock platform with telemetry enabled."""
    return await setup_platform(hass, [Platform.LOCK])


def vehicle_stream(entry: MockConfigEntry) -> TessieStreamVehicle:
    """Return the first vehicle's active stream."""
    stream = entry.runtime_data.vehicles[0].stream_vehicle
    assert stream is not None
    return stream


@pytest.fixture(name="stream")
def lock_stream(lock_entry: MockConfigEntry) -> TessieStreamVehicle:
    """Return the vehicle stream for lock-only tests."""
    return vehicle_stream(lock_entry)


async def setup_with_polling(hass: HomeAssistant) -> TessieStreamVehicle:
    """Keep the coordinator polling alongside streamed locks."""
    return vehicle_stream(
        await setup_platform(hass, [Platform.LOCK, Platform.BINARY_SENSOR])
    )


def started_stream(mock_start: MagicMock) -> TessieStream:
    """Return the stream passed to TessieStream.start."""
    stream = mock_start.call_args.args[0]
    assert isinstance(stream, TessieStream)
    return stream


def from_timestamp_ms(value: int) -> datetime:
    """Convert epoch milliseconds to a UTC datetime."""
    return datetime.fromtimestamp(value / 1000, UTC)


def make_snapshot(
    *,
    locked: bool = True,
    latch: str = "Engaged",
    is_user_present: bool = False,
    vehicle_ts: int | None = VEHICLE_MS,
    charge_ts: int = CHARGE_MS,
) -> dict[str, Any]:
    """Build a cached /state response with independent timestamps for each lock."""
    snapshot = deepcopy(TEST_VEHICLE_STATE_ONLINE)
    snapshot["vehicle_state"].update(
        locked=locked, is_user_present=is_user_present, timestamp=vehicle_ts
    )
    snapshot["charge_state"].update(charge_port_latch=latch, timestamp=charge_ts)
    return snapshot


def emit_frame(
    stream: TessieStreamVehicle,
    *,
    locked: bool | dict[str, Any] | None = None,
    latch: str | None = None,
    created_at: datetime | str | None = None,
    is_resend: bool = False,
) -> None:
    """Send a Fleet Telemetry frame to a streaming vehicle."""
    data: list[dict[str, Any]] = []
    if locked is not None:
        value = locked if isinstance(locked, dict) else {"booleanValue": locked}
        data.append({"key": "Locked", "value": value})
    if latch is not None:
        data.append(
            {"key": "ChargePortLatch", "value": {"chargePortLatchValue": latch}}
        )
    frame: dict[str, Any] = {"data": data}
    if created_at is not None:
        frame["createdAt"] = (
            created_at.isoformat().replace("+00:00", "Z")
            if isinstance(created_at, datetime)
            else created_at
        )
    if is_resend:
        frame["isResend"] = True
    stream.handle_message(frame)


def assert_state(hass: HomeAssistant, entity_id: str, expected: str) -> None:
    """Assert an entity has the expected state."""
    state = hass.states.get(entity_id)
    assert state is not None
    assert state.state == expected


def assert_locks(hass: HomeAssistant, *, door: str, cable: str) -> None:
    """Verify each lock independently after a shared update."""
    assert_state(hass, DOOR_LOCK, door)
    assert_state(hass, CABLE_LOCK, cable)


def registry_identities(
    entity_registry: er.EntityRegistry, entry_id: str
) -> dict[str, str | None]:
    """Return entity IDs mapped to unique IDs for an entry."""
    return {
        entry.entity_id: entry.unique_id
        for entry in er.async_entries_for_config_entry(entity_registry, entry_id)
    }


async def call_lock_service(
    hass: HomeAssistant, service: LockService, entity_id: str
) -> None:
    """Call a lock service and wait for completion."""
    await hass.services.async_call(
        LOCK_DOMAIN, service, {TargetKey.ENTITY_ID: [entity_id]}, blocking=True
    )


@asynccontextmanager
async def pending_command(
    hass: HomeAssistant,
    command: AsyncMock,
    service: LockService,
    entity_id: str = DOOR_LOCK,
) -> AsyncIterator[None]:
    """Keep the command in flight until the test releases it."""
    started = asyncio.Event()
    release = asyncio.Event()

    async def wait_for_response() -> dict[str, bool]:
        started.set()
        await release.wait()
        return {"result": True}

    command.side_effect = wait_for_response
    task = hass.async_create_task(call_lock_service(hass, service, entity_id))
    try:
        await asyncio.wait_for(started.wait(), timeout=2)
        yield
    finally:
        release.set()
        await task


async def unlock_door(hass: HomeAssistant, lock_commands: dict[str, AsyncMock]) -> None:
    """Unlock the door and verify the immediate state."""
    await call_lock_service(hass, LockService.UNLOCK, DOOR_LOCK)
    lock_commands["unlock"].assert_awaited_once()
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)


async def setup_manual_streaming_locks(hass: HomeAssistant) -> TessieStreamVehicle:
    """Set up streaming locks with manual refresh support."""
    await async_setup_component(hass, HOMEASSISTANT_DOMAIN, {})
    return vehicle_stream(await setup_platform(hass, [Platform.LOCK]))


async def request_manual_refresh(hass: HomeAssistant, entity_id: str) -> None:
    """Request a manual entity update and wait for completion."""
    await hass.services.async_call(
        HOMEASSISTANT_DOMAIN,
        HomeAssistantService.UPDATE_ENTITY,
        {TargetKey.ENTITY_ID: entity_id},
        blocking=True,
    )


async def advance_clock(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    delta: timedelta = POLL_INTERVAL,
    *,
    wait_background_tasks: bool = True,
) -> None:
    """Advance one poll interval or the specified duration."""
    freezer.tick(delta)
    async_fire_time_changed(hass)
    await hass.async_block_till_done(wait_background_tasks=wait_background_tasks)


async def assert_single_poll(
    hass: HomeAssistant, freezer: FrozenDateTimeFactory, mock_get_state: AsyncMock
) -> None:
    """One poll interval should cause one cached vehicle read."""
    mock_get_state.reset_mock()
    await advance_clock(hass, freezer)
    mock_get_state.assert_awaited_once_with(use_cache=True)


async def advance_without_state_read(
    hass: HomeAssistant, freezer: FrozenDateTimeFactory, mock_get_state: AsyncMock
) -> None:
    """Advance one poll interval and assert no state read is requested."""
    mock_get_state.reset_mock()
    await advance_clock(hass, freezer)
    mock_get_state.assert_not_awaited()


async def connect_stream(hass: HomeAssistant, stream: TessieStreamVehicle) -> None:
    """Connect the stream and finish reconnect rehydration."""
    set_stream_connected(stream, True)
    await hass.async_block_till_done(wait_background_tasks=True)


@asynccontextmanager
async def delayed_snapshot(
    hass: HomeAssistant,
    stream: TessieStreamVehicle,
    mock_get_state: AsyncMock,
    snapshot: dict[str, Any],
) -> AsyncIterator[None]:
    """Pause the reconnect read and finish it on leaving the context."""
    started = asyncio.Event()
    release = asyncio.Event()

    async def read(*args: Any, **kwargs: Any) -> dict[str, Any]:
        started.set()
        await release.wait()
        return snapshot

    mock_get_state.side_effect = read
    set_stream_connected(stream, True)
    try:
        await asyncio.wait_for(started.wait(), timeout=2)
        yield
    finally:
        release.set()
        await hass.async_block_till_done(wait_background_tasks=True)


async def reconnect_stream(hass: HomeAssistant, stream: TessieStreamVehicle) -> None:
    """Disconnect and reconnect the stream, finishing rehydration."""
    set_stream_connected(stream, False)
    await connect_stream(hass, stream)


async def test_streaming_locks(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_tessie_stream_start: MagicMock,
    mock_get_state: AsyncMock,
    lock_commands: dict[str, AsyncMock],
) -> None:
    """Test lock entities hydrated from /state and updated via Fleet Telemetry."""
    stream = await setup_with_polling(hass)
    mock_tessie_stream_start.assert_called_once()

    assert_locks(hass, door=LockState.LOCKED, cable=LockState.LOCKED)

    emit_frame(stream, locked=False, latch="ChargePortLatchDisengaged")
    await hass.async_block_till_done()

    assert_locks(hass, door=LockState.UNLOCKED, cable=LockState.UNLOCKED)

    mock_get_state.reset_mock()
    await advance_clock(hass, freezer)
    mock_get_state.assert_awaited_once()
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

    await call_lock_service(hass, LockService.LOCK, DOOR_LOCK)
    lock_commands["lock"].assert_awaited_once()
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)

    await unlock_door(hass, lock_commands)

    await call_lock_service(hass, LockService.UNLOCK, CABLE_LOCK)
    lock_commands["open_charge_port"].assert_awaited_once()
    assert_state(hass, CABLE_LOCK, LockState.UNLOCKED)

    with pytest.raises(ServiceValidationError):
        await call_lock_service(hass, LockService.LOCK, CABLE_LOCK)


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
        await setup_platform(hass, [Platform.LOCK])

    mock_tessie_stream_start.assert_not_called()
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)
    assert "Could not fetch Fleet Telemetry config" in caplog.text


async def test_streaming_error_reauth_handling(
    hass: HomeAssistant,
    mock_tessie_stream_start: MagicMock,
    lock_entry: MockConfigEntry,
) -> None:
    """Test reauth triggers on InvalidToken stream errors."""
    stream = started_stream(mock_tessie_stream_start)
    assert stream.on_auth_error is not None

    stream.on_auth_error(InvalidToken())
    await hass.async_block_till_done()

    flows = hass.config_entries.flow.async_progress()
    assert len(flows) == 1
    assert flows[0]["context"]["source"] == SOURCE_REAUTH
    assert flows[0]["context"]["entry_id"] == lock_entry.entry_id


@pytest.mark.parametrize("error", [NotFound(), Forbidden()])
@pytest.mark.usefixtures("lock_entry")
async def test_streaming_non_token_error(
    hass: HomeAssistant,
    mock_tessie_stream_start: MagicMock,
    caplog: pytest.LogCaptureFixture,
    error: TeslaFleetError,
) -> None:
    """Test non-token errors do not trigger reauth or log output."""
    stream = started_stream(mock_tessie_stream_start)
    assert stream.on_auth_error is not None

    caplog.clear()
    with caplog.at_level(logging.INFO, logger="homeassistant.components.tessie"):
        stream.on_auth_error(error)
        await hass.async_block_till_done()

    assert hass.config_entries.flow.async_progress() == []
    assert not caplog.records


@pytest.mark.usefixtures("lock_entry")
async def test_streaming_closes_on_homeassistant_stop(
    hass: HomeAssistant,
    mock_tessie_stream_start: MagicMock,
) -> None:
    """Test the stream closes when Home Assistant stops."""
    stream = started_stream(mock_tessie_stream_start)

    with patch.object(stream, "async_close", new_callable=AsyncMock) as mock_close:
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
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)

    set_stream_connected(stream, True)
    await advance_clock(hass, freezer, DISCONNECT_GRACE)
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)

    with caplog.at_level(logging.INFO):
        mock_get_state.side_effect = TeslaFleetError
        set_stream_connected(stream, False)
        await advance_clock(
            hass, freezer, DISCONNECT_GRACE, wait_background_tasks=False
        )
        assert_state(hass, DOOR_LOCK, STATE_UNAVAILABLE)
        assert caplog.text.count("is unavailable") == 1

        unlocked_state = make_snapshot(locked=False, vehicle_ts=VEHICLE_MS + 1_000)
        async with delayed_snapshot(hass, stream, mock_get_state, unlocked_state):
            assert caplog.text.count("is back online") == 1
            assert_state(hass, DOOR_LOCK, STATE_UNAVAILABLE)

            emit_frame(
                stream,
                created_at=from_timestamp_ms(VEHICLE_MS),
                is_resend=True,
                locked=True,
            )
            assert_state(hass, DOOR_LOCK, STATE_UNAVAILABLE)
        assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)


async def test_streaming_rehydrates_on_connect_and_respects_fresher_stream(
    hass: HomeAssistant,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test /state rehydration on connect and that fresher live frames are not overwritten."""
    assert_locks(hass, door=LockState.LOCKED, cable=LockState.LOCKED)

    mock_get_state.return_value = make_snapshot(locked=False, latch="Disengaged")
    await connect_stream(hass, stream)
    assert_locks(hass, door=LockState.UNLOCKED, cable=LockState.UNLOCKED)

    set_stream_connected(stream, False)
    stale_state = make_snapshot(locked=False, vehicle_ts=LIVE_MS - 5_000)
    async with delayed_snapshot(hass, stream, mock_get_state, stale_state):
        emit_frame(stream, created_at=LIVE_TIME, locked=True)
        await hass.async_block_till_done()
        assert_state(hass, DOOR_LOCK, LockState.LOCKED)
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)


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
    emit_frame(stream, created_at=LIVE_TIME, locked=False)
    await hass.async_block_till_done()
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

    freezer.tick(timedelta(seconds=1))
    mock_get_state.return_value = make_snapshot(vehicle_ts=snapshot_timestamp)

    await connect_stream(hass, stream)
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

    mock_get_state.return_value = make_snapshot(vehicle_ts=LIVE_MS + 5_000)
    await advance_clock(hass, freezer)
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)


async def test_streaming_orders_frames_by_created_at_metadata(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test delayed/resent frames with older createdAt do not overwrite newer state."""
    emit_frame(stream, created_at=LIVE_TIME, locked=False)
    await hass.async_block_till_done()
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

    emit_frame(
        stream, created_at=BASE_TIME + timedelta(seconds=5), is_resend=True, locked=True
    )
    await hass.async_block_till_done()
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

    freezer.tick(timedelta(seconds=1))
    mock_get_state.return_value = make_snapshot(vehicle_ts=LIVE_MS + 5_000)
    await connect_stream(hass, stream)
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)

    await reconnect_stream(hass, stream)
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)

    await advance_without_state_read(hass, freezer, mock_get_state)

    mock_get_state.return_value = make_snapshot(
        locked=False, vehicle_ts=LIVE_MS + 2_000
    )
    await reconnect_stream(hass, stream)
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)

    mock_get_state.return_value = {"state": "asleep"}
    await reconnect_stream(hass, stream)
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)

    mock_get_state.return_value = make_snapshot(
        locked=False, vehicle_ts=LIVE_MS + 10_000
    )
    await advance_clock(hass, freezer)
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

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
        pytest.param({**LOCK_TELEMETRY_CONFIG, "key_paired": False}, id="unpaired-key"),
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
    await setup_platform(hass, [Platform.LOCK])
    mock_tessie_stream_start.assert_not_called()
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)


async def test_streaming_rehydrate_retries_after_transient_state_failure(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test failed connect rehydration completes on the next successful coordinator poll."""
    mock_get_state.side_effect = TeslaFleetError()
    await connect_stream(hass, stream)
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)

    mock_get_state.side_effect = None
    mock_get_state.return_value = make_snapshot(locked=False)
    await advance_clock(hass, freezer)
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)


async def test_streaming_disconnect_does_not_cancel_shared_coordinator_refresh(
    hass: HomeAssistant,
    mock_get_state: AsyncMock,
) -> None:
    """Test disconnecting mid-rehydrate lets the shared refresh finish and discards stale result."""
    stream = await setup_with_polling(hass)
    user_present = "binary_sensor.test_user_present"
    assert_state(hass, user_present, STATE_OFF)
    unlocked_state = make_snapshot(locked=False, is_user_present=True)
    async with delayed_snapshot(hass, stream, mock_get_state, unlocked_state):
        set_stream_connected(stream, False)

    assert_state(hass, user_present, STATE_ON)
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)


async def test_streaming_polling_on_initial_connection_failure(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test locks share the vehicle poll when the stream never connects."""
    assert not stream.connected
    mock_get_state.return_value = make_snapshot(locked=False, latch="Disengaged")

    await advance_clock(hass, freezer)
    mock_get_state.assert_awaited_once_with(use_cache=True)
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)

    await advance_clock(hass, freezer, DISCONNECT_GRACE - POLL_INTERVAL)
    assert_locks(hass, door=LockState.UNLOCKED, cable=LockState.UNLOCKED)

    mock_get_state.side_effect = [TeslaFleetError()]
    await assert_single_poll(hass, freezer, mock_get_state)
    assert_locks(hass, door=STATE_UNAVAILABLE, cable=STATE_UNAVAILABLE)

    mock_get_state.side_effect = [TEST_VEHICLE_STATE_ONLINE]
    await assert_single_poll(hass, freezer, mock_get_state)
    assert_locks(hass, door=LockState.LOCKED, cable=LockState.LOCKED)


async def test_streaming_polling_during_outage(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    lock_commands: dict[str, AsyncMock],
) -> None:
    """Test polling respects the last telemetry and stops driving locks on reconnect."""
    stream = await setup_with_polling(hass)
    await connect_stream(hass, stream)

    emit_frame(stream, created_at=LIVE_TIME, locked=False)
    set_stream_connected(stream, False)
    snapshot = make_snapshot(latch="Disengaged", vehicle_ts=LIVE_MS - 1000)
    mock_get_state.return_value = snapshot

    await advance_clock(hass, freezer, DISCONNECT_GRACE)
    assert_state(hass, CABLE_LOCK, LockState.UNLOCKED)
    assert_state(hass, DOOR_LOCK, STATE_UNAVAILABLE)

    snapshot["vehicle_state"]["timestamp"] += 1000
    await advance_clock(hass, freezer)
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

    snapshot["vehicle_state"]["timestamp"] += 1000
    await advance_clock(hass, freezer)
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)

    await call_lock_service(hass, LockService.UNLOCK, DOOR_LOCK)
    lock_commands["unlock"].assert_awaited_once()
    await advance_clock(hass, freezer)
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

    await advance_clock(hass, freezer, DISCONNECT_GRACE * 2)
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

    mock_get_state.return_value = {"charge_state": snapshot["charge_state"]}
    await advance_clock(hass, freezer)
    assert_locks(hass, door=LockState.UNLOCKED, cable=LockState.UNLOCKED)

    mock_get_state.return_value = snapshot
    await connect_stream(hass, stream)
    emit_frame(stream, created_at=LIVE_TIME + timedelta(seconds=2), locked=True)
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)

    snapshot["vehicle_state"]["timestamp"] += 2000
    snapshot["vehicle_state"]["locked"] = False
    await assert_single_poll(hass, freezer, mock_get_state)
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)


async def test_streaming_manual_refresh(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
) -> None:
    """Test manual updates request cached state and respect newer live values."""
    stream = await setup_manual_streaming_locks(hass)
    await connect_stream(hass, stream)

    mock_get_state.return_value = make_snapshot(locked=False, latch="Disengaged")
    mock_get_state.reset_mock()
    await request_manual_refresh(hass, DOOR_LOCK)
    mock_get_state.assert_awaited_once_with(use_cache=True)
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

    await request_manual_refresh(hass, CABLE_LOCK)
    await request_manual_refresh(hass, DOOR_LOCK)
    mock_get_state.assert_awaited_once_with(use_cache=True)

    emit_frame(stream, created_at=LIVE_TIME, locked=True)
    await assert_single_poll(hass, freezer, mock_get_state)
    assert_locks(hass, door=LockState.LOCKED, cable=LockState.UNLOCKED)


async def test_streaming_coalesces_flapping_reconnect_refreshes(
    hass: HomeAssistant,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test rapid reconnect flapping coalesces to at most one follow-up /state refresh."""
    mock_get_state.reset_mock()
    async with delayed_snapshot(hass, stream, mock_get_state, make_snapshot()):
        mock_get_state.side_effect = None
        mock_get_state.return_value = make_snapshot(locked=False)

        for _ in range(4):
            set_stream_connected(stream, False)
            set_stream_connected(stream, True)

    assert mock_get_state.await_count == 2
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)


async def test_streaming_rehydrate_rejects_snapshot_older_than_startup_state(
    hass: HomeAssistant,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test first connect /state older than startup snapshot does not overwrite startup state."""
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)
    mock_get_state.return_value = make_snapshot(
        locked=False, vehicle_ts=VEHICLE_MS - 1_000
    )

    mock_get_state.reset_mock()
    await connect_stream(hass, stream)
    mock_get_state.assert_awaited_once()
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)


async def test_streaming_lock_skips_optimistic_write_on_mid_command_telemetry(
    hass: HomeAssistant,
    stream: TessieStreamVehicle,
    lock_commands: dict[str, AsyncMock],
) -> None:
    """Test optimistic lock write does not overwrite telemetry received during command."""
    async with pending_command(hass, lock_commands["lock"], LockService.LOCK):
        emit_frame(stream, created_at=LIVE_TIME, locked=True)
        emit_frame(stream, created_at=LIVE_TIME + timedelta(seconds=2), locked=False)
        assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)


async def _refresh_door_lock(hass: HomeAssistant, _stream: TessieStreamVehicle) -> None:
    """Request a cached reading through the entity update service."""
    await request_manual_refresh(hass, DOOR_LOCK)


@pytest.mark.parametrize(
    ("result", "error"),
    [
        pytest.param({"result": False}, HomeAssistantError, id="rejected"),
        pytest.param(asyncio.CancelledError(), asyncio.CancelledError, id="cancelled"),
    ],
)
@pytest.mark.parametrize(
    "recover",
    [
        pytest.param(_refresh_door_lock, id="manual"),
        pytest.param(reconnect_stream, id="reconnect"),
    ],
)
async def test_failed_command_preserves_lock_recovery(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    lock_commands: dict[str, AsyncMock],
    result: dict[str, bool] | asyncio.CancelledError,
    error: type[BaseException],
    recover: Callable[[HomeAssistant, TessieStreamVehicle], Awaitable[None]],
) -> None:
    """A failed lock command must not hide a poll newer than the last unlock."""
    await async_setup_component(hass, HOMEASSISTANT_DOMAIN, {})
    stream = await setup_with_polling(hass)
    await connect_stream(hass, stream)

    await call_lock_service(hass, LockService.UNLOCK, DOOR_LOCK)

    mock_get_state.return_value = make_snapshot(vehicle_ts=VEHICLE_MS + 5_000)
    await assert_single_poll(hass, freezer, mock_get_state)
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

    lock_commands["lock"].side_effect = [result]
    with pytest.raises(error):
        await call_lock_service(hass, LockService.LOCK, DOOR_LOCK)

    mock_get_state.reset_mock()
    await recover(hass, stream)
    mock_get_state.assert_awaited_once_with(use_cache=True)
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)


async def test_streaming_lock_ignores_frame_older_than_pre_command_poll(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    lock_commands: dict[str, AsyncMock],
) -> None:
    """A delayed frame older than the latest poll cannot suppress a lock command."""
    stream = await setup_with_polling(hass)
    await connect_stream(hass, stream)

    snapshot = make_snapshot(vehicle_ts=VEHICLE_MS + 10_000)
    mock_get_state.return_value = snapshot
    await assert_single_poll(hass, freezer, mock_get_state)

    async def _lock(*args: Any, **kwargs: Any) -> dict[str, bool]:
        created_at = from_timestamp_ms(snapshot["vehicle_state"]["timestamp"] - 5_000)
        emit_frame(stream, created_at=created_at, locked=False)
        return {"result": True}

    lock_commands["lock"].side_effect = _lock
    await call_lock_service(hass, LockService.LOCK, DOOR_LOCK)
    lock_commands["lock"].assert_awaited_once()
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)


async def disconnect_after_unlock(
    hass: HomeAssistant,
    stream: TessieStreamVehicle,
    freezer: FrozenDateTimeFactory,
    live: datetime,
) -> None:
    """Lose the stream long enough that the last unlock becomes unavailable."""
    await connect_stream(hass, stream)
    emit_frame(stream, created_at=live, locked=False)
    await hass.async_block_till_done()
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)
    set_stream_connected(stream, False)
    await advance_clock(hass, freezer, DISCONNECT_GRACE, wait_background_tasks=False)
    assert_state(hass, DOOR_LOCK, STATE_UNAVAILABLE)


async def test_streaming_restores_availability_on_equal_timestamp_reconnect(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test prolonged outage followed by equal-timestamp /state restores availability."""
    await disconnect_after_unlock(hass, stream, freezer, LIVE_TIME)

    mock_get_state.return_value = make_snapshot(locked=False, vehicle_ts=LIVE_MS)
    await connect_stream(hass, stream)
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

    await advance_without_state_read(hass, freezer, mock_get_state)


@pytest.mark.parametrize("metadata", [{"createdAt": "2026-12-23T01:00:10Z"}, {}])
async def test_streaming_newer_reconnect_snapshot_beats_resent_frame(
    metadata: dict[str, str],
    hass: HomeAssistant,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test a resent frame after reconnect does not suppress a newer /state snapshot."""
    newer_state = make_snapshot(locked=False, vehicle_ts=LIVE_MS + 5_000)
    async with delayed_snapshot(hass, stream, mock_get_state, newer_state):
        emit_frame(
            stream, created_at=metadata.get("createdAt"), is_resend=True, locked=True
        )
        await hass.async_block_till_done()
        assert_state(hass, DOOR_LOCK, LockState.LOCKED)
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)


async def test_streaming_invalid_frame_does_not_suppress_rehydrate(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test an invalid (None) frame does not complete pending reconnect rehydration."""
    mock_get_state.side_effect = TeslaFleetError()
    await advance_clock(hass, freezer, DISCONNECT_GRACE)
    assert_state(hass, DOOR_LOCK, STATE_UNAVAILABLE)

    await connect_stream(hass, stream)

    emit_frame(stream, created_at=LIVE_TIME, locked={"invalid": True})
    await hass.async_block_till_done()
    assert_state(hass, DOOR_LOCK, STATE_UNKNOWN)

    mock_get_state.side_effect = None
    mock_get_state.return_value = make_snapshot(
        locked=False, vehicle_ts=LIVE_MS + 5_000
    )
    await advance_clock(hass, freezer)
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)


async def test_streaming_partial_snapshots_complete_per_listener(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test alternating partial snapshots complete each streaming entity independently."""
    door_only = make_snapshot(locked=False)
    door_only.pop("charge_state")
    mock_get_state.return_value = door_only

    await connect_stream(hass, stream)
    assert_locks(hass, door=LockState.UNLOCKED, cable=LockState.LOCKED)

    cable_only = make_snapshot(latch="Disengaged")
    cable_only.pop("vehicle_state")
    mock_get_state.return_value = cable_only

    await advance_clock(hass, freezer)
    assert_locks(hass, door=LockState.UNLOCKED, cable=LockState.UNLOCKED)

    await advance_without_state_read(hass, freezer, mock_get_state)


async def test_streaming_unload_closes_stream_and_cancels_rehydrate(
    hass: HomeAssistant,
    mock_tessie_stream_start: MagicMock,
    mock_get_state: AsyncMock,
    lock_entry: MockConfigEntry,
) -> None:
    """Test unloading cancels an in-flight rehydrate task and closes the stream."""
    stream = started_stream(mock_tessie_stream_start)
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def _blocked_state(*args: Any, **kwargs: Any) -> dict[str, Any]:
        started.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            cancelled.set()
            raise
        return TEST_VEHICLE_STATE_ONLINE

    mock_get_state.side_effect = _blocked_state
    set_stream_connected(vehicle_stream(lock_entry), True)
    await started.wait()

    stream.async_close.reset_mock()
    with patch("homeassistant.components.tessie.PLATFORMS", [Platform.LOCK]):
        assert await hass.config_entries.async_unload(lock_entry.entry_id)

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
        LOCK_TELEMETRY_CONFIG,
        {"synced": False},
    ]

    entry = await setup_platform(hass, [Platform.LOCK])
    mock_tessie_stream_start.assert_called_once()

    first_vehicle, second_vehicle = entry.runtime_data.vehicles
    stream = first_vehicle.stream_vehicle
    assert stream is not None
    assert second_vehicle.stream_vehicle is None
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)
    assert_state(hass, "lock.second_car_lock", LockState.LOCKED)

    emit_frame(stream, created_at=LIVE_TIME, locked=False)
    await hass.async_block_till_done()
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)
    assert_state(hass, "lock.second_car_lock", LockState.LOCKED)


@pytest.mark.parametrize(
    ("field", "streamed", "polled"),
    [
        ("Locked", DOOR_LOCK, CABLE_LOCK),
        ("ChargePortLatch", CABLE_LOCK, DOOR_LOCK),
    ],
)
async def test_streaming_one_field_keeps_other_lock_polling(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_fleet_telemetry_config: AsyncMock,
    mock_get_state: AsyncMock,
    field: str,
    streamed: str,
    polled: str,
) -> None:
    """Test a vehicle can use streaming for just one of its locks."""
    mock_fleet_telemetry_config.return_value = {
        "synced": True,
        "config": {"fields": {field: {"interval_seconds": 1}}},
    }
    stream = vehicle_stream(await setup_platform(hass, [Platform.LOCK]))
    await connect_stream(hass, stream)

    emit_frame(
        stream, created_at=LIVE_TIME, locked=False, latch="ChargePortLatchDisengaged"
    )
    assert_state(hass, streamed, LockState.UNLOCKED)
    assert_state(hass, polled, LockState.LOCKED)

    mock_get_state.side_effect = [
        make_snapshot(locked=False, latch="Disengaged"),
        TEST_VEHICLE_STATE_ONLINE,
    ]
    await advance_clock(hass, freezer)
    assert_state(hass, polled, LockState.UNLOCKED)
    assert_state(hass, streamed, LockState.UNLOCKED)

    await advance_clock(hass, freezer)
    assert_state(hass, polled, LockState.LOCKED)
    assert_state(hass, streamed, LockState.UNLOCKED)


async def test_streaming_preserves_entity_registry_identity_across_reload(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    entity_registry: er.EntityRegistry,
    mock_fleet_telemetry_config: AsyncMock,
    mock_get_state: AsyncMock,
    lock_commands: dict[str, AsyncMock],
) -> None:
    """Test switching to streaming and back preserves existing lock entities."""
    mock_fleet_telemetry_config.return_value = {"synced": False}
    entry = await setup_platform(hass, [Platform.LOCK])

    polling_entries = registry_identities(entity_registry, entry.entry_id)
    assert entry.runtime_data.vehicles[0].stream_vehicle is None

    mock_fleet_telemetry_config.return_value = LOCK_TELEMETRY_CONFIG
    with patch("homeassistant.components.tessie.PLATFORMS", [Platform.LOCK]):
        assert await hass.config_entries.async_reload(entry.entry_id)
        await hass.async_block_till_done()

    streaming_entries = registry_identities(entity_registry, entry.entry_id)
    assert entry.runtime_data.vehicles[0].stream_vehicle is not None
    assert streaming_entries == polling_entries

    mock_fleet_telemetry_config.side_effect = TimeoutError()
    with patch("homeassistant.components.tessie.PLATFORMS", [Platform.LOCK]):
        assert await hass.config_entries.async_reload(entry.entry_id)
        await hass.async_block_till_done()

    assert entry.runtime_data.vehicles[0].stream_vehicle is None
    assert registry_identities(entity_registry, entry.entry_id) == polling_entries

    await unlock_door(hass, lock_commands)

    await assert_single_poll(hass, freezer, mock_get_state)
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)


async def test_streaming_cached_snapshot_does_not_revert_pending_command(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    lock_commands: dict[str, AsyncMock],
    stream: TessieStreamVehicle,
) -> None:
    """Test reconnect with unchanged pre-command /state does not revert an unlock."""
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)

    await unlock_door(hass, lock_commands)

    freezer.tick(timedelta(seconds=1))
    mock_get_state.return_value = deepcopy(TEST_VEHICLE_STATE_ONLINE)
    await connect_stream(hass, stream)
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

    mock_get_state.return_value = make_snapshot(vehicle_ts=VEHICLE_MS + 1_000)
    await advance_clock(hass, freezer)
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)


async def test_streaming_timestampless_live_frame_survives_cached_reconnect(
    hass: HomeAssistant,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test a timestamp-less live update after connect is not overwritten by cached /state."""
    emit_frame(stream, created_at=LIVE_TIME, locked=True)
    await hass.async_block_till_done()

    cached_state = make_snapshot(vehicle_ts=LIVE_MS + 1_000)
    async with delayed_snapshot(hass, stream, mock_get_state, cached_state):
        emit_frame(stream, locked=False)
        await hass.async_block_till_done()
        assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)


async def test_streaming_invalid_frame_recovers_on_equal_timestamp_snapshot(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test an equal-timestamp /state snapshot restores state after an invalid frame."""
    emit_frame(stream, created_at=LIVE_TIME, locked=False)
    emit_frame(stream, created_at=LIVE_TIME, locked={"invalid": True})
    await hass.async_block_till_done()
    assert_state(hass, DOOR_LOCK, STATE_UNKNOWN)

    same_ts_state = make_snapshot(vehicle_ts=LIVE_MS)
    mock_get_state.return_value = same_ts_state

    await connect_stream(hass, stream)
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)

    set_stream_connected(stream, False)
    partial = deepcopy(same_ts_state)
    partial["vehicle_state"].pop("locked")
    mock_get_state.return_value = partial
    await advance_clock(hass, freezer, DISCONNECT_GRACE)
    assert_state(hass, DOOR_LOCK, STATE_UNKNOWN)

    mock_get_state.return_value = same_ts_state
    await connect_stream(hass, stream)
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)

    await advance_without_state_read(hass, freezer, mock_get_state)


async def test_streaming_pending_command_ignores_pre_command_poll_and_equal_resend(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    lock_commands: dict[str, AsyncMock],
) -> None:
    """Test pre-command coordinator poll and equal-timestamp resend do not revert unlock."""
    stream = await setup_with_polling(hass)

    polled_state = make_snapshot(vehicle_ts=VEHICLE_MS + 10_000)
    mock_get_state.return_value = polled_state

    await advance_clock(hass, freezer)
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)

    await unlock_door(hass, lock_commands)

    emit_frame(
        stream,
        created_at=from_timestamp_ms(polled_state["vehicle_state"]["timestamp"]),
        is_resend=True,
        locked=True,
    )
    await hass.async_block_till_done()
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

    freezer.tick(timedelta(seconds=1))
    await connect_stream(hass, stream)
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)


async def test_streaming_rejected_stale_snapshot_keeps_unavailable(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test a rejected older /state snapshot after prolonged outage keeps entity unavailable."""
    live = BASE_TIME + timedelta(seconds=100)
    await disconnect_after_unlock(hass, stream, freezer, live)

    mock_get_state.return_value = make_snapshot(
        vehicle_ts=int(live.timestamp() * 1000) - 5_000
    )
    await connect_stream(hass, stream)
    assert_state(hass, DOOR_LOCK, STATE_UNAVAILABLE)


async def test_streaming_timestampless_resend_ignored_after_state_and_mid_command(
    hass: HomeAssistant,
    stream: TessieStreamVehicle,
    lock_commands: dict[str, AsyncMock],
) -> None:
    """Test timestamp-less and mid-command resends do not overwrite state or skip optimistic write."""
    async with pending_command(hass, lock_commands["unlock"], LockService.UNLOCK):
        emit_frame(stream, created_at=BASE_TIME, is_resend=True, locked=True)
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

    emit_frame(stream, is_resend=True, locked=True)
    await hass.async_block_till_done()
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)


async def test_streaming_unknown_charge_port_latch_and_malformed_lock(
    hass: HomeAssistant,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test unrecognized latch values report unknown and malformed values do not advance watermark."""
    emit_frame(
        stream,
        created_at=LIVE_TIME,
        locked={"stringValue": "not-a-bool"},
        latch="ChargePortLatchSNA",
    )
    await hass.async_block_till_done()
    assert_state(hass, CABLE_LOCK, STATE_UNKNOWN)
    assert_state(hass, DOOR_LOCK, STATE_UNKNOWN)

    mock_get_state.return_value = make_snapshot(
        locked=False, latch="Disengaged", vehicle_ts=LIVE_MS, charge_ts=LIVE_MS
    )
    await connect_stream(hass, stream)
    assert_locks(hass, door=LockState.UNLOCKED, cable=LockState.UNLOCKED)


async def test_streaming_retry_snapshot_supersedes_command_and_live_frame_clears_retry(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    lock_commands: dict[str, AsyncMock],
    stream: TessieStreamVehicle,
) -> None:
    """Test retry poll with newer timestamp supersedes unlock and post-connect live frame stops retry."""
    mock_get_state.side_effect = TeslaFleetError
    await connect_stream(hass, stream)

    await unlock_door(hass, lock_commands)

    mock_get_state.side_effect = None
    mock_get_state.return_value = make_snapshot(vehicle_ts=VEHICLE_MS + 5_000)
    await advance_clock(hass, freezer)
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)

    older_state = make_snapshot(vehicle_ts=VEHICLE_MS + 6_000)
    set_stream_connected(stream, False)
    async with delayed_snapshot(hass, stream, mock_get_state, older_state):
        emit_frame(
            stream,
            created_at=from_timestamp_ms(
                older_state["vehicle_state"]["timestamp"] + 5_000
            ),
            locked=False,
            latch="ChargePortLatchEngaged",
        )
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

    await advance_without_state_read(hass, freezer, mock_get_state)


@pytest.mark.parametrize(
    "finish_order",
    [
        pytest.param(("poll", "unlock"), id="poll-finishes-during-unlock"),
        pytest.param(("unlock", "poll"), id="poll-finishes-after-unlock"),
    ],
)
async def test_streaming_reconnect_ignores_poll_overlapping_unlock(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    lock_commands: dict[str, AsyncMock],
    finish_order: tuple[str, str],
) -> None:
    """Test a cached repeat of a routine poll started before unlock is ignored."""
    stream = await setup_with_polling(hass)
    await connect_stream(hass, stream)

    cached = make_snapshot(vehicle_ts=VEHICLE_MS + 5_000)
    release = {operation: asyncio.Event() for operation in finish_order}
    poll_started = asyncio.Event()
    poll_finished = asyncio.Event()
    unlock_started = asyncio.Event()

    async def _poll(*args: Any, **kwargs: Any) -> dict[str, Any]:
        poll_started.set()
        await release["poll"].wait()
        poll_finished.set()
        return cached

    async def _unlock(*args: Any, **kwargs: Any) -> dict[str, Any]:
        unlock_started.set()
        await release["unlock"].wait()
        set_stream_connected(stream, False)
        return {"result": True}

    mock_get_state.side_effect = _poll
    freezer.tick(POLL_INTERVAL)
    async_fire_time_changed(hass)
    await asyncio.wait_for(poll_started.wait(), timeout=2)

    freezer.tick(timedelta(seconds=1))
    lock_commands["unlock"].side_effect = _unlock
    task = hass.async_create_task(
        call_lock_service(hass, LockService.UNLOCK, DOOR_LOCK)
    )
    await asyncio.wait_for(unlock_started.wait(), timeout=2)
    finished: dict[str, Awaitable[Any]] = {
        "poll": poll_finished.wait(),
        "unlock": task,
    }
    for operation in finish_order:
        freezer.tick(timedelta(seconds=1))
        release[operation].set()
        await finished[operation]

    await hass.async_block_till_done(wait_background_tasks=True)
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

    mock_get_state.side_effect = None
    mock_get_state.return_value = cached
    mock_get_state.reset_mock()
    freezer.tick(timedelta(seconds=1))
    await connect_stream(hass, stream)
    mock_get_state.assert_awaited_once_with(use_cache=True)
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

    mock_get_state.return_value = make_snapshot(vehicle_ts=VEHICLE_MS + 10_000)
    await advance_clock(hass, freezer)
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)


async def test_streaming_delayed_pre_command_reconnect_does_not_revert_unlock(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    lock_commands: dict[str, AsyncMock],
    stream: TessieStreamVehicle,
) -> None:
    """Test an in-flight /state started before unlock does not revert the optimistic unlock."""
    intermediate_state = make_snapshot(vehicle_ts=VEHICLE_MS + 5_000)
    async with delayed_snapshot(hass, stream, mock_get_state, intermediate_state):
        emit_frame(stream, locked=True)

        freezer.tick(timedelta(seconds=1))
        await unlock_door(hass, lock_commands)
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

    partial = deepcopy(intermediate_state)
    partial["vehicle_state"].pop("locked")
    mock_get_state.side_effect = None
    mock_get_state.return_value = partial
    await advance_clock(hass, freezer)
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

    mock_get_state.return_value = intermediate_state
    await advance_clock(hass, freezer)
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

    mock_get_state.return_value = make_snapshot(vehicle_ts=VEHICLE_MS + 10_000)
    await advance_clock(hass, freezer)
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)


async def test_streaming_unparseable_snapshot_keeps_rehydration_pending(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Test an unrecognized /state latch value does not overwrite state or end retries."""
    assert_state(hass, CABLE_LOCK, LockState.LOCKED)

    mock_get_state.return_value = make_snapshot(
        latch="ChargePortLatchSNA", charge_ts=CHARGE_MS + 10_000
    )
    await connect_stream(hass, stream)
    assert_state(hass, CABLE_LOCK, LockState.LOCKED)

    mock_get_state.return_value = make_snapshot(
        latch="Disengaged", charge_ts=CHARGE_MS + 5_000
    )
    await advance_clock(hass, freezer)
    assert_state(hass, CABLE_LOCK, LockState.UNLOCKED)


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
        locked=False,
        latch="ChargePortLatchDisengaged",
    )
    await hass.async_block_till_done()
    assert_locks(hass, door=LockState.UNLOCKED, cable=LockState.UNLOCKED)

    await advance_without_state_read(hass, freezer, mock_get_state)


@pytest.mark.parametrize(
    ("offset", "error", "expected"),
    [
        pytest.param(1, None, LockState.LOCKED, id="newer-snapshot"),
        pytest.param(-1, None, LockState.UNLOCKED, id="older-snapshot"),
        pytest.param(0, TeslaFleetError(), LockState.UNLOCKED, id="failed-retry"),
        pytest.param(
            0, asyncio.CancelledError(), LockState.UNLOCKED, id="cancelled-read"
        ),
    ],
)
async def test_streaming_live_update_during_retry(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
    offset: int,
    error: TeslaFleetError | asyncio.CancelledError | None,
    expected: LockState,
) -> None:
    """Test a retry already in flight can finish without keeping polling active."""
    mock_get_state.side_effect = TeslaFleetError()
    await connect_stream(hass, stream)

    snapshot = make_snapshot(vehicle_ts=LIVE_MS + offset * 1000)
    response = AsyncMock(return_value=snapshot, side_effect=error)
    started = asyncio.Event()
    release = asyncio.Event()

    async def _retry(*args: Any, **kwargs: Any) -> dict[str, Any]:
        started.set()
        await release.wait()
        return await response()

    mock_get_state.side_effect = _retry
    freezer.tick(POLL_INTERVAL)
    async_fire_time_changed(hass)
    await asyncio.wait_for(started.wait(), timeout=2)
    emit_frame(
        stream, created_at=LIVE_TIME, locked=False, latch="ChargePortLatchDisengaged"
    )
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

    release.set()
    await hass.async_block_till_done(wait_background_tasks=True)
    assert_locks(hass, door=expected, cable=LockState.UNLOCKED)

    await advance_without_state_read(hass, freezer, mock_get_state)


@pytest.mark.parametrize(
    ("entity_id", "unlock_command", "second_service", "expected_state"),
    [
        pytest.param(
            DOOR_LOCK, "unlock", LockService.LOCK, LockState.LOCKED, id="door"
        ),
        pytest.param(
            CABLE_LOCK,
            "open_charge_port",
            LockService.UNLOCK,
            LockState.UNLOCKED,
            id="cable",
        ),
    ],
)
@pytest.mark.usefixtures("lock_entry")
async def test_streaming_lock_commands_are_serialized(
    hass: HomeAssistant,
    lock_commands: dict[str, AsyncMock],
    entity_id: str,
    unlock_command: str,
    second_service: LockService,
    expected_state: LockState,
) -> None:
    """A second command waits for the first response."""
    unlock_mock = lock_commands[unlock_command]
    async with pending_command(hass, unlock_mock, LockService.UNLOCK, entity_id):
        second = hass.async_create_task(
            call_lock_service(hass, second_service, entity_id)
        )
        unlock_mock.assert_awaited_once()
        lock_commands["lock"].assert_not_awaited()
    await second
    assert unlock_mock.await_count + lock_commands["lock"].await_count == 2

    assert_state(hass, entity_id, expected_state)


async def _setup_partial_poll(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
) -> tuple[TessieStreamVehicle, dict[str, Any]]:
    """Start an outage with one missing lock reading after a live unlock."""
    stream = vehicle_stream(await setup_platform(hass, [Platform.LOCK]))
    snapshot = make_snapshot(vehicle_ts=LIVE_MS)
    snapshot["vehicle_state"].pop("locked")
    emit_frame(stream, created_at=LIVE_TIME, locked=False)
    mock_get_state.return_value = snapshot
    await advance_clock(hass, freezer, DISCONNECT_GRACE)
    assert_locks(hass, door=STATE_UNKNOWN, cable=LockState.LOCKED)

    return stream, snapshot


async def test_partial_poll_during_outage(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
) -> None:
    """A missing field leaves only that lock unknown during polling fallback."""
    _, snapshot = await _setup_partial_poll(hass, freezer, mock_get_state)
    snapshot["vehicle_state"]["locked"] = True
    await advance_clock(hass, freezer)
    assert_state(hass, DOOR_LOCK, STATE_UNKNOWN)

    snapshot["vehicle_state"]["locked"] = False
    await advance_clock(hass, freezer)
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

    snapshot["vehicle_state"]["locked"] = True
    snapshot["vehicle_state"]["timestamp"] += 1000
    await advance_clock(hass, freezer)
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)


@pytest.mark.parametrize(
    ("offset", "locked", "expected"),
    [
        pytest.param(0, False, LockState.UNLOCKED, id="matching"),
        pytest.param(1000, True, LockState.LOCKED, id="newer"),
    ],
)
async def test_reconnect_after_partial_poll(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    offset: int,
    locked: bool,
    expected: LockState,
) -> None:
    """A conflicting reconnect snapshot must not end recovery for an unknown lock."""
    stream, snapshot = await _setup_partial_poll(hass, freezer, mock_get_state)
    snapshot["vehicle_state"]["locked"] = True
    mock_get_state.reset_mock()
    await connect_stream(hass, stream)
    mock_get_state.assert_awaited_once_with(use_cache=True)
    assert_state(hass, DOOR_LOCK, STATE_UNKNOWN)

    snapshot["vehicle_state"]["timestamp"] += offset
    snapshot["vehicle_state"]["locked"] = locked
    await assert_single_poll(hass, freezer, mock_get_state)
    assert_state(hass, DOOR_LOCK, expected)

    await advance_without_state_read(hass, freezer, mock_get_state)


async def test_retry_stops_when_locks_disabled(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    entity_registry: er.EntityRegistry,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """Disabling the last lock releases the retry even during persistent failures."""
    mock_get_state.side_effect = TeslaFleetError
    await connect_stream(hass, stream)
    mock_get_state.assert_awaited_once()
    entity_registry.async_update_entity(
        DOOR_LOCK, disabled_by=er.RegistryEntryDisabler.USER
    )
    entity_registry.async_update_entity(
        CABLE_LOCK, disabled_by=er.RegistryEntryDisabler.USER
    )
    await hass.async_block_till_done(wait_background_tasks=True)
    await advance_without_state_read(hass, freezer, mock_get_state)


async def test_manual_refresh_survives_live_recovery(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
) -> None:
    """Finishing reconnect recovery must not cancel a queued manual snapshot."""
    stream = await setup_manual_streaming_locks(hass)
    mock_get_state.side_effect = TeslaFleetError
    await connect_stream(hass, stream)
    mock_get_state.reset_mock()
    await request_manual_refresh(hass, DOOR_LOCK)
    await request_manual_refresh(hass, DOOR_LOCK)
    mock_get_state.assert_awaited_once()

    live = datetime(2025, 1, 1, tzinfo=UTC)
    emit_frame(stream, created_at=live, locked=False, latch="ChargePortLatchDisengaged")
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

    snapshot = make_snapshot(vehicle_ts=int(live.timestamp() * 1000) + 10_000)
    mock_get_state.side_effect = None
    mock_get_state.return_value = snapshot
    await assert_single_poll(hass, freezer, mock_get_state)
    assert_locks(hass, door=LockState.LOCKED, cable=LockState.UNLOCKED)

    await advance_without_state_read(hass, freezer, mock_get_state)


@pytest.mark.parametrize(
    ("requesters", "expected_reads", "expected_state"),
    [
        pytest.param([DOOR_LOCK], 0, LockState.LOCKED, id="last"),
        pytest.param([DOOR_LOCK, CABLE_LOCK], 1, LockState.UNLOCKED, id="shared"),
    ],
)
async def test_manual_refresh_disabled_requester(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    entity_registry: er.EntityRegistry,
    mock_get_state: AsyncMock,
    requesters: list[str],
    expected_reads: int,
    expected_state: LockState,
) -> None:
    """Only remaining requesters should receive a queued manual refresh."""
    stream = await setup_manual_streaming_locks(hass)
    await connect_stream(hass, stream)
    mock_get_state.reset_mock()
    for entity_id in (DOOR_LOCK, *requesters):
        await request_manual_refresh(hass, entity_id)
    mock_get_state.assert_awaited_once()
    entity_registry.async_update_entity(
        DOOR_LOCK, disabled_by=er.RegistryEntryDisabler.USER
    )
    await hass.async_block_till_done(wait_background_tasks=True)
    mock_get_state.return_value = make_snapshot(
        latch="Disengaged", charge_ts=CHARGE_MS + 1000
    )
    mock_get_state.reset_mock()
    await advance_clock(hass, freezer)
    assert mock_get_state.await_count == expected_reads
    assert_state(hass, CABLE_LOCK, expected_state)


async def test_resend_after_undated_live_update(
    hass: HomeAssistant,
    mock_get_state: AsyncMock,
    stream: TessieStreamVehicle,
) -> None:
    """A dated snapshot restores ordering after an undated live frame."""
    resend_time = LIVE_TIME + timedelta(seconds=2)
    emit_frame(stream, locked=False)
    emit_frame(stream, created_at=resend_time, is_resend=True, locked=True)
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)

    mock_get_state.return_value = make_snapshot(
        locked=False, vehicle_ts=VEHICLE_MS + 1_000
    )
    await connect_stream(hass, stream)
    emit_frame(stream, created_at=resend_time, is_resend=True, locked=True)
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)


async def test_manual_refresh_during_read(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
) -> None:
    """A request during reconnect needs a read started after the request."""
    stream = await setup_manual_streaming_locks(hass)
    async with delayed_snapshot(
        hass, stream, mock_get_state, TEST_VEHICLE_STATE_ONLINE
    ):
        await request_manual_refresh(hass, DOOR_LOCK)
        mock_get_state.side_effect = None
        mock_get_state.return_value = make_snapshot(
            locked=False, vehicle_ts=VEHICLE_MS + 1_000
        )
    await advance_clock(hass, freezer)
    assert mock_get_state.await_count == 2
    assert_state(hass, DOOR_LOCK, LockState.UNLOCKED)
