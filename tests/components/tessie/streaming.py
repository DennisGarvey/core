"""Shared helpers for Tessie Fleet Telemetry streaming tests."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any
from unittest.mock import AsyncMock

from freezegun.api import FrozenDateTimeFactory
from pytest_homeassistant.common import MockConfigEntry, async_fire_time_changed
from tesla_fleet_api.tessie import TessieStreamVehicle

from homeassistant.components.homeassistant import (
    DOMAIN as HOMEASSISTANT_DOMAIN,
    HomeAssistantService,
)
from homeassistant.components.tessie.const import STREAM_DISCONNECT_GRACE_PERIOD
from homeassistant.components.tessie.coordinator import TESSIE_SYNC_INTERVAL
from homeassistant.const import TargetKey
from homeassistant.core import HomeAssistant
from homeassistant.helpers import entity_registry as er

from .common import set_stream_connected

POLL_INTERVAL = timedelta(seconds=TESSIE_SYNC_INTERVAL)
DISCONNECT_GRACE = timedelta(seconds=STREAM_DISCONNECT_GRACE_PERIOD)


def vehicle_stream(entry: MockConfigEntry) -> TessieStreamVehicle:
    """Return the first vehicle's active stream."""
    stream = entry.runtime_data.vehicles[0].stream_vehicle
    assert stream is not None
    return stream


def assert_state(hass: HomeAssistant, entity_id: str, expected: str) -> None:
    """Assert an entity has the expected state."""
    state = hass.states.get(entity_id)
    assert state is not None
    assert state.state == expected


def registry_identities(
    entity_registry: er.EntityRegistry, entry_id: str
) -> dict[str, str | None]:
    """Return entity IDs mapped to unique IDs for an entry."""
    return {
        entry.entity_id: entry.unique_id
        for entry in er.async_entries_for_config_entry(entity_registry, entry_id)
    }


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

    async def read(*, use_cache: bool) -> dict[str, Any]:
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
