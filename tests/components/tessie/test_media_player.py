"""Test the Tessie media player platform."""

from copy import deepcopy
from datetime import timedelta
from unittest.mock import AsyncMock, patch

from freezegun.api import FrozenDateTimeFactory
import pytest
from pytest_homeassistant.common import async_fire_time_changed
from syrupy.assertion import SnapshotAssertion

from homeassistant.components.media_player import (
    DOMAIN as MEDIA_PLAYER_DOMAIN,
    MediaPlayerService,
    MediaPlayerServiceArgument,
    MediaPlayerState,
)
from homeassistant.components.tessie.coordinator import TESSIE_SYNC_INTERVAL
from homeassistant.const import STATE_UNAVAILABLE, Platform, TargetKey
from homeassistant.core import HomeAssistant
from homeassistant.helpers import entity_registry as er

from .common import (
    ERROR_CONNECTION,
    TEST_VEHICLE_STATE_ONLINE,
    set_stream_connected,
    setup_platform,
)

WAIT = timedelta(seconds=TESSIE_SYNC_INTERVAL)

MEDIA_TELEMETRY_CONFIG = {
    "synced": True,
    "key_paired": True,
    "config": {
        "fields": {
            "MediaPlaybackStatus": {"interval_seconds": 60},
            "MediaAudioVolume": {"interval_seconds": 60},
            "MediaNowPlayingDuration": {"interval_seconds": 60},
            "MediaNowPlayingElapsed": {"interval_seconds": 60},
            "MediaNowPlayingTitle": {"interval_seconds": 60},
            "MediaNowPlayingArtist": {"interval_seconds": 60},
            "MediaNowPlayingAlbum": {"interval_seconds": 60},
            "MediaNowPlayingStation": {"interval_seconds": 60},
            "MediaPlaybackSource": {"interval_seconds": 60},
        }
    },
}


async def test_media_player(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    snapshot: SnapshotAssertion,
    entity_registry: er.EntityRegistry,
    mock_get_state: AsyncMock,
) -> None:
    """Tests that the media player entity is correct when idle."""

    entry = await setup_platform(hass, [Platform.MEDIA_PLAYER])

    entity_entries = er.async_entries_for_config_entry(entity_registry, entry.entry_id)

    assert entity_entries
    for entity_entry in entity_entries:
        assert entity_entry == snapshot(name=f"{entity_entry.entity_id}-entry")
        assert (state := hass.states.get(entity_entry.entity_id))
        assert state == snapshot(name=f"{entity_entry.entity_id}-paused")

        # The refresh fixture has music playing
        freezer.tick(WAIT)
        async_fire_time_changed(hass)
        await hass.async_block_till_done(wait_background_tasks=True)

        assert hass.states.get(entity_entry.entity_id) == snapshot(
            name=f"{entity_entry.entity_id}-playing"
        )


async def test_streaming_media_player(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_fleet_telemetry_config: AsyncMock,
) -> None:
    """Test media player entity hydrated from /state and updated via Fleet Telemetry."""
    mock_fleet_telemetry_config.return_value = MEDIA_TELEMETRY_CONFIG

    entry = await setup_platform(hass, [Platform.MEDIA_PLAYER])
    vehicle = entry.runtime_data.vehicles[0]
    assert vehicle.stream_vehicle is not None

    state = hass.states.get("media_player.test_media_player")
    assert state is not None
    assert state.state == MediaPlayerState.IDLE

    vehicle.stream_vehicle.handle_message(
        {
            "data": [
                {
                    "key": "MediaPlaybackStatus",
                    "value": {"mediaStatusValue": "MediaStatusPlaying"},
                },
                {"key": "MediaAudioVolume", "value": {"doubleValue": 5.1666667}},
                {
                    "key": "MediaNowPlayingTitle",
                    "value": {"stringValue": "Stream Song"},
                },
                {
                    "key": "MediaNowPlayingArtist",
                    "value": {"stringValue": "Stream Artist"},
                },
                {
                    "key": "MediaNowPlayingAlbum",
                    "value": {"stringValue": "Stream Album"},
                },
                {
                    "key": "MediaNowPlayingStation",
                    "value": {"stringValue": "Stream Radio"},
                },
                {"key": "MediaPlaybackSource", "value": {"stringValue": "Spotify"}},
                {"key": "MediaNowPlayingDuration", "value": {"intValue": 180000}},
                {"key": "MediaNowPlayingElapsed", "value": {"intValue": 30000}},
            ]
        }
    )
    await hass.async_block_till_done()

    state = hass.states.get("media_player.test_media_player")
    assert state is not None
    assert state.state == MediaPlayerState.PLAYING
    assert state.attributes["volume_level"] == pytest.approx(0.5, abs=0.01)
    assert state.attributes["media_title"] == "Stream Song"
    assert state.attributes["media_artist"] == "Stream Artist"
    assert state.attributes["media_album_name"] == "Stream Album"
    assert state.attributes["media_playlist"] == "Stream Radio"
    assert state.attributes["source"] == "Spotify"
    assert state.attributes["media_duration"] == 180
    assert state.attributes["media_position"] == 30
    assert state.attributes["media_position_updated_at"] is not None

    freezer.tick(WAIT)
    async_fire_time_changed(hass)
    await hass.async_block_till_done(wait_background_tasks=True)

    state = hass.states.get("media_player.test_media_player")
    assert state is not None
    assert state.attributes["media_title"] == "Stream Song"

    # Numeric stringValue payloads (older telemetry configs) are coerced cleanly
    vehicle.stream_vehicle.handle_message(
        {
            "data": [
                {"key": "MediaAudioVolume", "value": {"stringValue": "3.1"}},
                {"key": "MediaNowPlayingDuration", "value": {"stringValue": "240000"}},
                {"key": "MediaNowPlayingElapsed", "value": {"stringValue": "60000"}},
            ]
        }
    )
    await hass.async_block_till_done()

    state = hass.states.get("media_player.test_media_player")
    assert state is not None
    assert state.attributes["volume_level"] == pytest.approx(0.3, abs=0.01)
    assert state.attributes["media_duration"] == 240
    assert state.attributes["media_position"] == 60

    entity_id = "media_player.test_media_player"
    with patch(
        "tesla_fleet_api.tessie.Vehicle.adjust_volume",
        new_callable=AsyncMock,
        return_value={"response": {"result": True}},
    ) as mock_vol:
        await hass.services.async_call(
            MEDIA_PLAYER_DOMAIN,
            MediaPlayerService.VOLUME_SET,
            {
                TargetKey.ENTITY_ID: [entity_id],
                MediaPlayerServiceArgument.VOLUME_LEVEL: 0.5,
            },
            blocking=True,
        )
        mock_vol.assert_awaited_once_with(pytest.approx(0.5 * 31 / 3))
    assert hass.states.get(entity_id).attributes["volume_level"] == pytest.approx(0.5)

    # Advance time while playing, then pause — playhead freezes instead of snapping back
    freezer.tick(timedelta(seconds=15))
    with patch(
        "tesla_fleet_api.tessie.Vehicle.media_toggle_playback",
        new_callable=AsyncMock,
        return_value={"response": {"result": True}},
    ) as mock_toggle:
        await hass.services.async_call(
            MEDIA_PLAYER_DOMAIN,
            MediaPlayerService.MEDIA_PAUSE,
            {TargetKey.ENTITY_ID: [entity_id]},
            blocking=True,
        )
        mock_toggle.assert_awaited_once_with()
    paused_state = hass.states.get(entity_id)
    assert paused_state is not None
    assert paused_state.state == MediaPlayerState.PAUSED
    assert paused_state.attributes["media_position"] == pytest.approx(75, abs=1.0)

    with patch(
        "tesla_fleet_api.tessie.Vehicle.media_toggle_playback",
        return_value={"response": {"result": True}},
    ) as mock_play:
        await hass.services.async_call(
            MEDIA_PLAYER_DOMAIN,
            MediaPlayerService.MEDIA_PLAY,
            {TargetKey.ENTITY_ID: entity_id},
            blocking=True,
        )
        mock_play.assert_awaited_once_with()
    assert hass.states.get(entity_id).state == MediaPlayerState.PLAYING

    with patch(
        "tesla_fleet_api.tessie.Vehicle.media_next_track",
        new_callable=AsyncMock,
        return_value={"response": {"result": True}},
    ) as mock_next:
        await hass.services.async_call(
            MEDIA_PLAYER_DOMAIN,
            MediaPlayerService.MEDIA_NEXT_TRACK,
            {TargetKey.ENTITY_ID: [entity_id]},
            blocking=True,
        )
        mock_next.assert_awaited_once_with()

    with patch(
        "tesla_fleet_api.tessie.Vehicle.media_prev_track",
        new_callable=AsyncMock,
        return_value={"response": {"result": True}},
    ) as mock_prev:
        await hass.services.async_call(
            MEDIA_PLAYER_DOMAIN,
            MediaPlayerService.MEDIA_PREVIOUS_TRACK,
            {TargetKey.ENTITY_ID: [entity_id]},
            blocking=True,
        )
        mock_prev.assert_awaited_once_with()


async def test_media_partial_telemetry(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_fleet_telemetry_config: AsyncMock,
    mock_get_state: AsyncMock,
) -> None:
    """Polling supplies missing attributes without rolling back live ones."""
    mock_fleet_telemetry_config.return_value = {
        "synced": True,
        "config": {"fields": {"MediaAudioVolume": {"interval_seconds": 1}}},
    }
    entry = await setup_platform(hass, [Platform.MEDIA_PLAYER])
    stream = entry.runtime_data.vehicles[0].stream_vehicle
    assert stream is not None
    set_stream_connected(stream, True)
    await hass.async_block_till_done(wait_background_tasks=True)
    stream.handle_message(
        {
            "createdAt": "2026-12-23T01:00:10Z",
            "data": [{"key": "MediaAudioVolume", "value": {"doubleValue": 3.1}}],
        }
    )
    snapshot = deepcopy(TEST_VEHICLE_STATE_ONLINE)
    snapshot["vehicle_state"]["media_info"]["now_playing_title"] = "Next track"
    mock_get_state.return_value = snapshot
    freezer.tick(WAIT)
    async_fire_time_changed(hass)
    await hass.async_block_till_done(wait_background_tasks=True)
    state = hass.states.get("media_player.test_media_player")
    assert state.attributes["volume_level"] == pytest.approx(0.3)
    assert state.attributes["media_title"] == "Next track"

    # A volume signal alone cannot tell us whether a playback toggle is safe.
    mock_get_state.side_effect = ERROR_CONNECTION
    freezer.tick(WAIT)
    async_fire_time_changed(hass)
    await hass.async_block_till_done(wait_background_tasks=True)
    assert hass.states.get("media_player.test_media_player").state == STATE_UNAVAILABLE
