"""Order observations and commands independently for each vehicle field."""

from collections.abc import Callable
from dataclasses import dataclass
import math
import time
from typing import Any

from homeassistant.core import callback

from .coordinator import TessieStateUpdateCoordinator
from .models import TessieVehicleData


def stream_float(value: Any) -> float | None:
    """Coerce a Fleet Telemetry numeric or stringValue payload to float."""
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except TypeError, ValueError, OverflowError:
        return None
    return number if math.isfinite(number) else None


def stream_int(value: Any) -> int | None:
    """Coerce a Fleet Telemetry numeric or stringValue payload to int."""
    number = stream_float(value)
    return None if number is None else int(number)


def stream_round(value: Any, decimals: int) -> int | float | None:
    """Round a Fleet Telemetry number to the cached /state API precision."""
    number = stream_float(value)
    if number is None:
        return None
    rounded = round(number, decimals)
    return int(rounded) if rounded == int(rounded) else rounded


def _identity(value: Any) -> Any:
    return value


@dataclass(frozen=True, slots=True)
class TessieStreamField:
    """Map a telemetry signal to the representation used by a /state field."""

    name: str | tuple[str, ...] | None
    convert: Callable[[Any], Any] = _identity
    parse_snapshot: Callable[[Any], Any] = _identity
    stream_only: bool = False
    optional: bool = False
    nullable: bool = False
    member: str | None = None
    invalid_value: Any = None

    @property
    def names(self) -> tuple[str, ...]:
        """Return the signals required to populate this field."""
        if self.name is None:
            return ()
        return self.name if isinstance(self.name, tuple) else (self.name,)

    def supported(self, vehicle: TessieVehicleData) -> bool:
        """Return whether the vehicle streams all required signals."""
        return bool(self.names) and vehicle.streams_fields(*self.names)

    def can_create(self, vehicle: TessieVehicleData, key: str) -> bool:
        """Only expose optional sensors when the vehicle has a source for them."""
        if self.stream_only:
            return self.supported(vehicle)
        return (
            not self.optional
            or key in vehicle.data_coordinator.data
            or self.supported(vehicle)
        )


_STATE_SECTIONS = ("vehicle_state_", "charge_state_", "climate_state_", "drive_state_")


class StreamValue:
    """Keep independent ordering and command state for one vehicle attribute."""

    live_updates: int = 0
    _last_live_update_at: float = 0.0
    _undated_live_update: bool = False
    _last_stream_valid: bool = True
    _last_stream_value: Any = None
    _command_at: float | None = None
    _last_stream_ts_ms: float = 0.0
    _last_snapshot_ts_ms: float = 0.0

    def __init__(
        self,
        coordinator: TessieStateUpdateCoordinator,
        key: str,
        field: TessieStreamField,
    ) -> None:
        """Seed the field with its startup snapshot and timestamp."""
        self.coordinator = coordinator
        self.data_key = key
        self.field = field
        prefix = next((p for p in _STATE_SECTIONS if key.startswith(p)), None)
        self._timestamp_key = f"{prefix}timestamp" if prefix else None
        self._parts: dict[str, Any] = {}
        self._in_flight_snapshots: dict[int, float] = {}
        self.value = field.parse_snapshot(coordinator.data.get(key))
        self.available = not field.stream_only
        self._record_snapshot_timestamp(coordinator.data)

    def _snapshot_timestamp_ms(self, data: dict[str, Any]) -> float | None:
        """Return the epoch-ms timestamp for this entity's section in a /state snapshot."""
        ts = data.get(self._timestamp_key) if self._timestamp_key else None
        return float(ts) if isinstance(ts, (int, float)) else None

    def _usable_snapshot_timestamp_ms(self, data: dict[str, Any]) -> float:
        """Return the snapshot timestamp only if the field has a usable value."""
        if self.field.parse_snapshot(data.get(self.data_key)) is None:
            return 0.0
        return self._snapshot_timestamp_ms(data) or 0.0

    def _record_snapshot_timestamp(self, data: dict[str, Any]) -> None:
        """Remember the latest usable snapshot."""
        self._last_snapshot_ts_ms = max(
            self._last_snapshot_ts_ms, self._usable_snapshot_timestamp_ms(data)
        )

    def _is_stale(self, timestamp: float, latest: float) -> bool:
        """A pending command also excludes repeats of the last observation."""
        return timestamp < latest or (
            self._command_at is not None and 0 < timestamp == latest
        )

    def apply_frame(
        self, name: str, value: Any, frame_ts: float | None, is_resend: bool
    ) -> bool:
        """Accept a telemetry reading unless a newer observation already exists."""
        last_vehicle_ts = max(
            self._last_stream_ts_ms,
            self._last_snapshot_ts_ms,
            *self._in_flight_snapshots.values(),
        )
        if is_resend:
            if self._undated_live_update or (
                self.field.stream_only and not self.live_updates
            ):
                return False
            if frame_ts is None and (
                self._command_at is not None
                or last_vehicle_ts > 0
                or self._last_live_update_at > 0
            ):
                return False
        if (
            frame_ts is not None
            and last_vehicle_ts > 0
            and self._is_stale(frame_ts, last_vehicle_ts)
        ):
            return False
        if value is None:
            value = self.field.invalid_value
        if self.field.member is not None and isinstance(value, dict):
            if self.field.member not in value:
                return False
            value = value[self.field.member]
        if isinstance(self.field.name, tuple):
            self._parts[name] = value
            value = self._parts
        parsed = self.field.convert(value) if value is not None else None
        self.value = parsed
        if not is_resend:
            self.available = True
        self._last_stream_valid = parsed is not None
        if frame_ts is not None:
            self._last_stream_value = parsed
            self._last_stream_ts_ms = frame_ts
        if parsed is None:
            return True
        if not is_resend:
            self.live_updates += 1
            self._last_live_update_at = time.monotonic()
            self._undated_live_update = frame_ts is None
        self._command_at = None
        return True

    def apply_snapshot(self, data: dict[str, Any], connected_at: float) -> bool:
        """Rehydrate from /state unless a fresher update arrived; return True when done."""
        snapshot_ts = self._snapshot_timestamp_ms(data)
        parsed_value = self.field.parse_snapshot(data.get(self.data_key))
        if (
            self._command_at is not None
            and self.coordinator.last_refresh_started_at < self._command_at
        ):
            if parsed_value is not None and snapshot_ts is not None:
                self._last_snapshot_ts_ms = max(self._last_snapshot_ts_ms, snapshot_ts)
            return False
        has_live_update = (
            self._command_at is None
            and self._last_live_update_at >= connected_at
            and self._last_stream_valid
        )
        if parsed_value is None and not (
            self.field.nullable and (self.data_key in data or snapshot_ts is not None)
        ):
            return has_live_update
        last_vehicle_ts = max(self._last_stream_ts_ms, self._last_snapshot_ts_ms)
        if has_live_update and (
            snapshot_ts is None
            or self._undated_live_update
            or (self._last_stream_ts_ms > 0 and snapshot_ts <= self._last_stream_ts_ms)
        ):
            return True
        if snapshot_ts is None:
            if last_vehicle_ts > 0 or self._command_at is not None:
                return False
        elif self._is_stale(snapshot_ts, last_vehicle_ts):
            return False
        # A matching snapshot can fill a gap left by a partial fallback poll.
        elif (
            0 < self._last_stream_ts_ms == snapshot_ts
            and self._last_stream_valid
            and (self._undated_live_update or parsed_value != self._last_stream_value)
        ):
            return True
        self._parts.clear()
        self.value = parsed_value
        self._last_stream_valid = True
        self._command_at = None
        if snapshot_ts is not None:
            self._undated_live_update = False
            if snapshot_ts == self._last_stream_ts_ms:
                self._last_stream_value = parsed_value
            self._last_snapshot_ts_ms = max(self._last_snapshot_ts_ms, snapshot_ts)
        return True

    def command_started(self, sequence: int) -> int:
        """Reject frames older than the latest poll and capture the live update count."""
        self._in_flight_snapshots[sequence] = self._usable_snapshot_timestamp_ms(
            self.coordinator.data
        )
        return self.live_updates

    def command_finished(self, sequence: int) -> float:
        """Release the frame cutoff for this command, including on failure."""
        return self._in_flight_snapshots.pop(sequence)

    def command_completed(self, value: Any, snapshot_ts: float) -> None:
        """Protect the optimistic value against cached pre-command readings."""
        self._record_snapshot_timestamp(self.coordinator.data)
        self._last_snapshot_ts_ms = max(self._last_snapshot_ts_ms, snapshot_ts)
        self._command_at = time.monotonic()
        self._last_stream_valid = True
        self.value = value
        self.coordinator.async_on_refresh_finished(self._handle_command_refresh)

    @callback
    def _handle_command_refresh(self) -> None:
        """Ignore cached repeats of a poll that overlapped the command."""
        if self._command_at is not None and self.coordinator.last_update_success:
            self._record_snapshot_timestamp(self.coordinator.data)

    def poll(self, data: dict[str, Any]) -> None:
        """Use cached state during an outage without undoing pending commands."""
        if self.apply_snapshot(data, time.monotonic()) or self._command_at is not None:
            self.available = True
        else:
            snapshot_ts = self._snapshot_timestamp_ms(data)
            last_vehicle_ts = max(self._last_stream_ts_ms, self._last_snapshot_ts_ms)
            if self.field.parse_snapshot(data.get(self.data_key)) is None and (
                snapshot_ts is None or snapshot_ts >= last_vehicle_ts
            ):
                self.value = None
                self.available = True
            else:
                self.available = False
