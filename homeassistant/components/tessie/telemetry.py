"""Order observations independently for each vehicle field."""

from collections.abc import Callable
from dataclasses import dataclass
import math
import time
from typing import Any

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

    name: str | None
    convert: Callable[[Any], Any] = _identity
    nullable: bool = False
    member: str | None = None

    def supported(self, vehicle: TessieVehicleData) -> bool:
        """Return whether the vehicle streams all required signals."""
        return self.name is not None and vehicle.streams_fields(self.name)


_STATE_SECTIONS = ("vehicle_state_", "charge_state_", "climate_state_", "drive_state_")


class StreamValue:
    """Keep independent ordering for one vehicle attribute."""

    _last_live_update_at: float = 0.0
    _undated_live_update: bool = False
    _last_stream_valid: bool = True
    _last_stream_value: Any = None
    _last_stream_ts_ms: float = 0.0
    _last_snapshot_ts_ms: float = 0.0

    def __init__(
        self,
        coordinator: TessieStateUpdateCoordinator,
        key: str,
        field: TessieStreamField,
    ) -> None:
        """Seed the field with its startup snapshot and timestamp."""
        self.data_key = key
        self.field = field
        prefix = next((p for p in _STATE_SECTIONS if key.startswith(p)), None)
        self._timestamp_key = f"{prefix}timestamp" if prefix else None
        self.value = coordinator.data.get(key)
        self.available = True
        self._record_snapshot_timestamp(coordinator.data)

    def _snapshot_timestamp_ms(self, data: dict[str, Any]) -> float | None:
        """Return the epoch-ms timestamp for this entity's section in a /state snapshot."""
        ts = data.get(self._timestamp_key) if self._timestamp_key else None
        return float(ts) if isinstance(ts, (int, float)) else None

    def _usable_snapshot_timestamp_ms(self, data: dict[str, Any]) -> float:
        """Return the snapshot timestamp only if the field has a usable value."""
        if data.get(self.data_key) is None:
            return 0.0
        return self._snapshot_timestamp_ms(data) or 0.0

    def _record_snapshot_timestamp(self, data: dict[str, Any]) -> None:
        """Remember the latest usable snapshot."""
        self._last_snapshot_ts_ms = max(
            self._last_snapshot_ts_ms, self._usable_snapshot_timestamp_ms(data)
        )

    def apply_frame(self, value: Any, frame_ts: float | None, is_resend: bool) -> bool:
        """Accept a telemetry reading unless a newer observation already exists."""
        last_vehicle_ts = max(
            self._last_stream_ts_ms,
            self._last_snapshot_ts_ms,
        )
        if is_resend:
            if self._undated_live_update:
                return False
            if frame_ts is None and (
                last_vehicle_ts > 0 or self._last_live_update_at > 0
            ):
                return False
        if frame_ts is not None and last_vehicle_ts > 0 and frame_ts < last_vehicle_ts:
            return False
        if self.field.member is not None and isinstance(value, dict):
            if self.field.member not in value:
                return False
            value = value[self.field.member]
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
            self._last_live_update_at = time.monotonic()
            self._undated_live_update = frame_ts is None
        return True

    def apply_snapshot(self, data: dict[str, Any], connected_at: float) -> bool:
        """Rehydrate from /state unless a fresher update arrived; return True when done."""
        snapshot_ts = self._snapshot_timestamp_ms(data)
        parsed_value = data.get(self.data_key)
        has_live_update = (
            self._last_live_update_at >= connected_at and self._last_stream_valid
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
            if last_vehicle_ts > 0:
                return False
        elif snapshot_ts < last_vehicle_ts:
            return False
        # A matching snapshot can fill a gap left by a partial fallback poll.
        elif (
            0 < self._last_stream_ts_ms == snapshot_ts
            and self._last_stream_valid
            and (self._undated_live_update or parsed_value != self._last_stream_value)
        ):
            return True
        self.value = parsed_value
        self._last_stream_valid = True
        if snapshot_ts is not None:
            self._undated_live_update = False
            if snapshot_ts == self._last_stream_ts_ms:
                self._last_stream_value = parsed_value
            self._last_snapshot_ts_ms = max(self._last_snapshot_ts_ms, snapshot_ts)
        return True

    def poll(self, data: dict[str, Any]) -> None:
        """Use cached state during an outage."""
        if self.apply_snapshot(data, time.monotonic()):
            self.available = True
        else:
            snapshot_ts = self._snapshot_timestamp_ms(data)
            last_vehicle_ts = max(self._last_stream_ts_ms, self._last_snapshot_ts_ms)
            if data.get(self.data_key) is None and (
                snapshot_ts is None or snapshot_ts >= last_vehicle_ts
            ):
                self.value = None
                self.available = True
            else:
                self.available = False
