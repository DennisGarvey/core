"""Media Player platform for Tessie integration."""

from typing import override

from homeassistant.components.media_player import (
    MediaPlayerDeviceClass,
    MediaPlayerEntity,
    MediaPlayerEntityFeature,
    MediaPlayerState,
)
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.entity_platform import AddConfigEntryEntitiesCallback
from homeassistant.util import dt as dt_util

from . import TessieConfigEntry
from .entity import TessieEntity
from .models import TessieVehicleData
from .telemetry import TessieStreamField, stream_float, stream_int

STATES = {
    "Playing": MediaPlayerState.PLAYING,
    "Paused": MediaPlayerState.PAUSED,
    "Stopped": MediaPlayerState.IDLE,
    "MediaStatusPlaying": MediaPlayerState.PLAYING,
    "MediaStatusPaused": MediaPlayerState.PAUSED,
    "MediaStatusStopped": MediaPlayerState.IDLE,
}

# Tesla uses 31 steps, in 0.333 increments up to 10.333
VOLUME_STEP = 1 / 31
VOLUME_FACTOR = 31 / 3  # 10.333

PARALLEL_UPDATES = 0

SUPPORTED_MEDIA_FEATURES = (
    MediaPlayerEntityFeature.NEXT_TRACK
    | MediaPlayerEntityFeature.PAUSE
    | MediaPlayerEntityFeature.PLAY
    | MediaPlayerEntityFeature.PREVIOUS_TRACK
    | MediaPlayerEntityFeature.VOLUME_SET
)


async def async_setup_entry(
    hass: HomeAssistant,
    entry: TessieConfigEntry,
    async_add_entities: AddConfigEntryEntitiesCallback,
) -> None:
    """Set up the Tessie Media platform from a config entry."""
    data = entry.runtime_data

    async_add_entities(TessieMediaEntity(vehicle) for vehicle in data.vehicles)


class TessieMediaEntity(TessieEntity, MediaPlayerEntity):
    """Vehicle media player."""

    _attr_device_class = MediaPlayerDeviceClass.SPEAKER
    _attr_volume_step = VOLUME_STEP
    _attr_supported_features = SUPPORTED_MEDIA_FEATURES

    def __init__(
        self,
        vehicle: TessieVehicleData,
    ) -> None:
        """Initialize the media player entity."""
        super().__init__(
            vehicle,
            "media",
            "vehicle_state_media_info_media_playback_status",
            stream_fields={
                "vehicle_state_media_info_media_playback_status": TessieStreamField(
                    "MediaPlaybackStatus"
                ),
                "vehicle_state_media_info_audio_volume": TessieStreamField(
                    "MediaAudioVolume", stream_float
                ),
                "vehicle_state_media_info_now_playing_duration": TessieStreamField(
                    "MediaNowPlayingDuration", stream_int, nullable=True
                ),
                "vehicle_state_media_info_now_playing_elapsed": TessieStreamField(
                    "MediaNowPlayingElapsed", stream_int, nullable=True
                ),
                "vehicle_state_media_info_now_playing_title": TessieStreamField(
                    "MediaNowPlayingTitle", nullable=True
                ),
                "vehicle_state_media_info_now_playing_artist": TessieStreamField(
                    "MediaNowPlayingArtist", nullable=True
                ),
                "vehicle_state_media_info_now_playing_album": TessieStreamField(
                    "MediaNowPlayingAlbum", nullable=True
                ),
                "vehicle_state_media_info_now_playing_station": TessieStreamField(
                    "MediaNowPlayingStation", nullable=True
                ),
                "vehicle_state_media_info_now_playing_source": TessieStreamField(
                    "MediaPlaybackSource", nullable=True
                ),
            },
        )
        self._playing = self.state == MediaPlayerState.PLAYING
        self._elapsed = self.get("vehicle_state_media_info_now_playing_elapsed")
        self._update_position()

    def _update_position(self) -> None:
        """Anchor playback to the last elapsed time reported by the car."""
        if not self.media_duration or self._elapsed is None:
            self._attr_media_position = None
            self._attr_media_position_updated_at = None
            return
        self._attr_media_position = self._elapsed / 1000
        if self.vehicle.streams_fields("MediaNowPlayingElapsed"):
            self._attr_media_position_updated_at = dt_util.utcnow()

    @callback
    @override
    def _handle_vehicle_update(self) -> None:
        """Freeze the interpolated position when playback pauses."""
        playing = self.state == MediaPlayerState.PLAYING
        elapsed = self.get("vehicle_state_media_info_now_playing_elapsed")
        if (
            elapsed != self._elapsed
            or not self.media_duration
            or self._attr_media_position is None
        ):
            self._elapsed = elapsed
            self._update_position()
        elif playing != self._playing and self._attr_media_position_updated_at:
            now = dt_util.utcnow()
            if not playing:
                delta = (now - self._attr_media_position_updated_at).total_seconds()
                self._attr_media_position = min(
                    self.media_duration, self._attr_media_position + max(0, int(delta))
                )
            self._attr_media_position_updated_at = now
        self._playing = playing
        super()._handle_vehicle_update()

    @property
    @override
    def state(self) -> MediaPlayerState:
        """State of the player."""
        return STATES.get(
            self._value,
            MediaPlayerState.OFF,
        )

    @property
    @override
    def volume_level(self) -> float | None:
        """Volume level of the media player (0..1)."""
        volume = self.get("vehicle_state_media_info_audio_volume", 0)
        return None if volume is None else volume / VOLUME_FACTOR

    @property
    @override
    def media_duration(self) -> int | None:
        """Duration of current playing media in seconds."""
        if duration := self.get("vehicle_state_media_info_now_playing_duration"):
            return duration / 1000
        return None

    @property
    @override
    def media_title(self) -> str | None:
        """Title of current playing media."""
        if title := self.get("vehicle_state_media_info_now_playing_title"):
            return title
        return None

    @property
    @override
    def media_artist(self) -> str | None:
        """Artist of current playing media, music track only."""
        if artist := self.get("vehicle_state_media_info_now_playing_artist"):
            return artist
        return None

    @property
    @override
    def media_album_name(self) -> str | None:
        """Album name of current playing media, music track only."""
        if album := self.get("vehicle_state_media_info_now_playing_album"):
            return album
        return None

    @property
    @override
    def media_playlist(self) -> str | None:
        """Title of Playlist currently playing."""
        if playlist := self.get("vehicle_state_media_info_now_playing_station"):
            return playlist
        return None

    @property
    @override
    def source(self) -> str | None:
        """Name of the current input source."""
        if source := self.get("vehicle_state_media_info_now_playing_source"):
            return source
        return None

    @override
    async def async_set_volume_level(self, volume: float) -> None:
        """Set volume level, range 0..1."""
        await self.run(
            self.api.adjust_volume(volume * VOLUME_FACTOR),
            updates={"vehicle_state_media_info_audio_volume": volume * VOLUME_FACTOR},
        )

    @override
    async def async_media_play(self) -> None:
        """Send play command."""
        if self.state != MediaPlayerState.PLAYING:
            await self.run(
                self.api.media_toggle_playback(),
                updates={"vehicle_state_media_info_media_playback_status": "Playing"},
            )

    @override
    async def async_media_pause(self) -> None:
        """Send pause command."""
        if self.state == MediaPlayerState.PLAYING:
            await self.run(
                self.api.media_toggle_playback(),
                updates={"vehicle_state_media_info_media_playback_status": "Paused"},
            )

    @override
    async def async_media_next_track(self) -> None:
        """Send next track command."""
        await self.run(self.api.media_next_track())

    @override
    async def async_media_previous_track(self) -> None:
        """Send previous track command."""
        await self.run(self.api.media_prev_track())
