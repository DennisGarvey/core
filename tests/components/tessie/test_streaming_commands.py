"""Tests for Tessie Fleet Telemetry streaming lock commands."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

from freezegun.api import FrozenDateTimeFactory
import pytest
from pytest_homeassistant.common import MockConfigEntry, async_fire_time_changed
from tesla_fleet_api.exceptions import TeslaFleetError
from tesla_fleet_api.tessie import TessieStreamVehicle

from homeassistant.components.homeassistant import DOMAIN as HOMEASSISTANT_DOMAIN
from homeassistant.components.lock import DOMAIN as LOCK_DOMAIN, LockService, LockState
from homeassistant.const import STATE_UNAVAILABLE, STATE_UNKNOWN, Platform, TargetKey
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError
from homeassistant.helpers import entity_registry as er
from homeassistant.setup import async_setup_component

from .common import TEST_VEHICLE_STATE_ONLINE, set_stream_connected, setup_platform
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


@pytest.fixture(name="stream")
def lock_stream(lock_entry: MockConfigEntry) -> TessieStreamVehicle:
    """Return the vehicle stream for lock-only tests."""
    return vehicle_stream(lock_entry)


async def setup_with_polling(hass: HomeAssistant) -> TessieStreamVehicle:
    """Keep the coordinator polling alongside streamed locks."""
    return vehicle_stream(
        await setup_platform(hass, [Platform.LOCK, Platform.BINARY_SENSOR])
    )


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
    locked: bool | dict[str, str] | None = None,
    latch: str | None = None,
    created_at: datetime | str | None = None,
    is_resend: bool = False,
) -> None:
    """Send a Fleet Telemetry frame to a streaming vehicle."""
    data: list[dict[str, object]] = []
    if locked is not None:
        value = locked if isinstance(locked, dict) else {"booleanValue": locked}
        data.append({"key": "Locked", "value": value})
    if latch is not None:
        data.append(
            {"key": "ChargePortLatch", "value": {"chargePortLatchValue": latch}}
        )
    frame: dict[str, object] = {"data": data}
    if created_at is not None:
        frame["createdAt"] = (
            created_at.isoformat().replace("+00:00", "Z")
            if isinstance(created_at, datetime)
            else created_at
        )
    if is_resend:
        frame["isResend"] = True
    stream.handle_message(frame)


def assert_locks(hass: HomeAssistant, *, door: str, cable: str) -> None:
    """Verify each lock independently after a shared update."""
    assert_state(hass, DOOR_LOCK, door)
    assert_state(hass, CABLE_LOCK, cable)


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

    async def _lock() -> dict[str, bool]:
        created_at = from_timestamp_ms(snapshot["vehicle_state"]["timestamp"] - 5_000)
        emit_frame(stream, created_at=created_at, locked=False)
        return {"result": True}

    lock_commands["lock"].side_effect = _lock
    await call_lock_service(hass, LockService.LOCK, DOOR_LOCK)
    lock_commands["lock"].assert_awaited_once()
    assert_state(hass, DOOR_LOCK, LockState.LOCKED)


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
    """Test an equally dated snapshot can replace malformed lock and latch values."""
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

    async def _poll(*, use_cache: bool) -> dict[str, Any]:
        poll_started.set()
        await release["poll"].wait()
        poll_finished.set()
        return cached

    async def _unlock() -> dict[str, Any]:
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
