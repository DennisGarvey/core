"""Tessie parent entity class."""

from abc import abstractmethod
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from functools import partial
from inspect import isawaitable
import time
from typing import Any, override

from homeassistant.core import CALLBACK_TYPE, callback
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers.device_registry import DeviceInfo
from homeassistant.helpers.entity import Entity
from homeassistant.helpers.event import async_call_later
from homeassistant.helpers.update_coordinator import CoordinatorEntity
from homeassistant.util import dt as dt_util

from .const import DOMAIN, STREAM_DISCONNECT_GRACE_PERIOD
from .coordinator import (
    TessieEnergyHistoryCoordinator,
    TessieEnergySiteInfoCoordinator,
    TessieEnergySiteLiveCoordinator,
    TessieStateUpdateCoordinator,
)
from .helpers import handle_vehicle_command
from .models import TessieEnergyData, TessieVehicleData


class TessieBaseEntity(
    CoordinatorEntity[
        TessieStateUpdateCoordinator
        | TessieEnergySiteInfoCoordinator
        | TessieEnergySiteLiveCoordinator
        | TessieEnergyHistoryCoordinator
    ]
):
    """Parent class for Tessie entities."""

    _attr_has_entity_name = True

    def __init__(
        self,
        coordinator: TessieStateUpdateCoordinator
        | TessieEnergySiteInfoCoordinator
        | TessieEnergySiteLiveCoordinator
        | TessieEnergyHistoryCoordinator,
        key: str,
        data_key: str | None = None,
    ) -> None:
        """Initialize common aspects of a Tessie entity."""

        self.key = key
        self.data_key = data_key or key
        self._attr_translation_key = key
        super().__init__(coordinator)
        self._async_update_attrs()

    @property
    def _value(self) -> Any:
        """Return value from coordinator data."""
        return self.coordinator.data.get(self.data_key)

    def get(self, key: str | None = None, default: Any | None = None) -> Any:
        """Return a specific value from coordinator data."""
        return self.coordinator.data.get(key or self.data_key, default)

    @callback
    @override
    def _handle_coordinator_update(self) -> None:
        """Handle updated data from the coordinator."""
        self._async_update_attrs()
        super()._handle_coordinator_update()

    @abstractmethod
    def _async_update_attrs(self) -> None:
        """Update the attributes of the entity."""


def stream_float(value: Any) -> float | None:
    """Coerce a Fleet Telemetry numeric or stringValue payload to float."""
    if value is None or isinstance(value, bool):
        return None
    try:
        return float(value)
    except TypeError, ValueError:
        return None


def stream_int(value: Any) -> int | None:
    """Coerce a Fleet Telemetry numeric or stringValue payload to int."""
    number = stream_float(value)
    return None if number is None else int(number)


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


_STATE_SECTIONS = ("vehicle_state", "charge_state", "climate_state", "drive_state")


class _StreamValue:
    """Keep independent ordering and command state for one vehicle attribute."""

    live_updates: int = 0
    _last_live_update_at: float = 0.0
    _last_live_update_has_ts: bool = False
    _last_stream_valid: bool = True
    _last_command_at: float = 0.0
    _command_pending: bool = False
    _last_stream_ts_ms: float = 0.0
    _last_snapshot_ts_ms: float = 0.0

    def __init__(
        self,
        coordinator: TessieStateUpdateCoordinator,
        key: str,
        field: TessieStreamField,
    ) -> None:
        self.coordinator = coordinator
        self.data_key = key
        self.field = field
        self._parts: dict[str, Any] = {}
        self.value = field.parse_snapshot(coordinator.data.get(key))
        self.available = not field.stream_only
        self._record_snapshot_timestamp(coordinator.data)

    def _snapshot_timestamp_ms(self, data: dict[str, Any]) -> float | None:
        """Return the epoch-ms timestamp for this entity's section in a /state snapshot."""
        for section in _STATE_SECTIONS:
            if self.data_key.startswith(f"{section}_"):
                ts = data.get(f"{section}_timestamp")
                return float(ts) if isinstance(ts, (int, float)) else None
        return None

    def _record_snapshot_timestamp(self, data: dict[str, Any]) -> None:
        """Remember the timestamp only for snapshots with a usable field value."""
        if self.field.parse_snapshot(data.get(self.data_key)) is not None:
            self._last_snapshot_ts_ms = max(
                self._last_snapshot_ts_ms, self._snapshot_timestamp_ms(data) or 0.0
            )

    def apply_frame(
        self, name: str, value: Any, frame_ts: float | None, is_resend: bool
    ) -> bool:
        """Accept a telemetry reading unless a newer observation already exists."""
        last_vehicle_ts = max(self._last_stream_ts_ms, self._last_snapshot_ts_ms)
        if (
            is_resend
            and frame_ts is None
            and (
                self._command_pending
                or last_vehicle_ts > 0
                or self._last_live_update_at > 0
            )
        ):
            return False
        if (
            frame_ts is not None
            and last_vehicle_ts > 0
            and (
                frame_ts < last_vehicle_ts
                or (self._command_pending and frame_ts <= last_vehicle_ts)
            )
        ):
            return False
        if self.field.member is not None and isinstance(value, dict):
            if self.field.member not in value:
                return False
            value = value[self.field.member]
        if isinstance(self.field.name, tuple):
            self._parts[name] = value
            value = self._parts
        parsed = self.field.convert(value) if value is not None else None
        self.value = parsed
        if parsed is not None:
            if not is_resend:
                self.available = True
                self.live_updates += 1
                self._last_live_update_at = time.monotonic()
                self._last_live_update_has_ts = frame_ts is not None
            self._last_stream_valid = True
            self._command_pending = False
            if frame_ts is not None:
                self._last_stream_ts_ms = frame_ts
        else:
            self._last_stream_valid = False
        return True

    def apply_snapshot(self, data: dict[str, Any], connected_at: float) -> bool:
        """Rehydrate from /state unless a fresher update arrived; return True when done."""
        snapshot_ts = self._snapshot_timestamp_ms(data)
        parsed_value = self.field.parse_snapshot(data.get(self.data_key))
        if (
            self._command_pending
            and self.coordinator.last_refresh_started_at < self._last_command_at
        ):
            if parsed_value is not None and snapshot_ts is not None:
                self._last_snapshot_ts_ms = max(self._last_snapshot_ts_ms, snapshot_ts)
            return False
        if parsed_value is None and not (
            self.field.nullable and (self.data_key in data or snapshot_ts is not None)
        ):
            return self._last_live_update_at >= connected_at and self._last_stream_valid
        last_vehicle_ts = max(self._last_stream_ts_ms, self._last_snapshot_ts_ms)
        if (
            self._last_live_update_at >= connected_at
            and self._last_stream_valid
            and (
                snapshot_ts is None
                or not self._last_live_update_has_ts
                or (
                    self._last_stream_ts_ms > 0
                    and snapshot_ts <= self._last_stream_ts_ms
                )
            )
        ):
            return True
        if snapshot_ts is None:
            if last_vehicle_ts > 0 or self._command_pending:
                return False
        elif (
            (
                self._command_pending
                and last_vehicle_ts > 0
                and snapshot_ts <= last_vehicle_ts
            )
            or (self._last_stream_ts_ms > 0 and snapshot_ts < self._last_stream_ts_ms)
            or (
                self._last_snapshot_ts_ms > 0
                and snapshot_ts < self._last_snapshot_ts_ms
            )
        ):
            return False
        elif 0 < self._last_stream_ts_ms == snapshot_ts and self._last_stream_valid:
            return True
        self._parts.clear()
        self.value = parsed_value
        self._last_stream_valid = True
        self._command_pending = False
        if snapshot_ts is not None:
            self._last_snapshot_ts_ms = max(self._last_snapshot_ts_ms, snapshot_ts)
        return True

    def command_completed(self, value: Any, data_before: dict[str, Any]) -> None:
        """Protect the optimistic value against cached pre-command readings."""
        self._record_snapshot_timestamp(data_before)
        self._record_snapshot_timestamp(self.coordinator.data)
        self._last_command_at = time.monotonic()
        self._command_pending = True
        self._last_stream_valid = True
        self.value = value
        self.coordinator.async_on_refresh_finished(self._handle_command_refresh)

    @callback
    def _handle_command_refresh(self) -> None:
        """Ignore cached repeats of a poll that overlapped the command."""
        if self._command_pending and self.coordinator.last_update_success:
            self._record_snapshot_timestamp(self.coordinator.data)

    def poll(self, data: dict[str, Any]) -> None:
        """Use cached state during an outage without undoing pending commands."""
        if self.apply_snapshot(data, time.monotonic()) or self._command_pending:
            self.available = True
        else:
            snapshot_ts = self._snapshot_timestamp_ms(data)
            last_vehicle_ts = max(self._last_stream_ts_ms, self._last_snapshot_ts_ms)
            if self.field.parse_snapshot(data.get(self.data_key)) is None and (
                snapshot_ts is None or snapshot_ts >= last_vehicle_ts
            ):
                self.value = None
                self.available = True
                self._last_stream_valid = False
            else:
                self.available = False


class TessieEntity(Entity):
    """Vehicle entity using the shared coordinator and configured telemetry fields."""

    _attr_has_entity_name = True
    _attr_should_poll = False
    _disconnect_unsub: CALLBACK_TYPE | None = None
    _poll_unsub: CALLBACK_TYPE | None = None
    _command_sequence = 0
    _fallback = False
    _poll_received = False

    def __init__(
        self,
        vehicle: TessieVehicleData,
        key: str,
        data_key: str | None = None,
        *,
        stream_fields: Mapping[str, TessieStreamField] | None = None,
    ) -> None:
        """Initialize the vehicle entity and its supported telemetry fields."""
        self.vehicle = vehicle
        self.coordinator = vehicle.data_coordinator
        self.api = vehicle.api
        self.vin = vehicle.vin
        self.key = key
        self.data_key = data_key or key
        self._attr_translation_key = key
        self._attr_unique_id = f"{vehicle.vin}-{key}"
        self._attr_device_info = vehicle.device
        fields = stream_fields or {}
        self._streams = {
            name: _StreamValue(self.coordinator, name, field)
            for name, field in fields.items()
            if field.supported(vehicle)
        }
        self._cached_fields = [
            state for state in self._streams.values() if not state.field.stream_only
        ]
        self._last_successful_command: dict[str, int] = {}
        self._pending: list[_StreamValue] = []
        self._needs_polling = len(self._streams) < len(fields) or not self._streams
        self._primary_polled = not self._streams or (
            self.data_key in fields and self.data_key not in self._streams
        )

    @property
    @override
    def available(self) -> bool:
        """Keep live fields available independently of the vehicle API."""
        if self._primary_polled and not self.coordinator.last_update_success:
            return False
        return all(state.available for state in self._streams.values())

    @property
    def _value(self) -> Any:
        """Return the primary vehicle value."""
        return self.get()

    def get(self, key: str | None = None, default: Any = None) -> Any:
        """Use telemetry for subscribed fields and polling for the rest."""
        key = key or self.data_key
        if state := self._streams.get(key):
            return state.value
        return self.coordinator.data.get(key, default)

    @override
    async def async_added_to_hass(self) -> None:
        """Subscribe to configured fields and keep unconfigured attributes polling."""
        await super().async_added_to_hass()
        if self._needs_polling:
            self.async_on_remove(self.coordinator.async_add_listener(self._handle_poll))
        stream = self.vehicle.stream_vehicle
        if not self._streams or stream is None:
            return
        signals: dict[str, list[_StreamValue]] = {}
        for state in self._streams.values():
            for name in state.field.names:
                signals.setdefault(name, []).append(state)
        for name, states in signals.items():
            self.async_on_remove(
                stream.listen_field(name, partial(self._handle_frame, name, states))
            )
        if self._cached_fields:
            self.async_on_remove(
                partial(
                    self.coordinator.async_cancel_snapshot, self._handle_manual_refresh
                )
            )
            self.async_on_remove(self.vehicle.add_rehydrate_listener(self._rehydrate))
        self.async_on_remove(stream.listen_connection(self._handle_connection))
        self.async_on_remove(self._stop_polling)
        self._handle_connection(stream.connected)

    @callback
    def _handle_vehicle_update(self) -> None:
        """Publish the current vehicle state."""
        self.async_write_ha_state()

    async def async_update(self) -> None:
        """Request cached state on a manual entity update."""
        if not self.enabled:
            return
        if self._cached_fields:
            await self.coordinator.async_request_snapshot(self._handle_manual_refresh)
        elif self._needs_polling:
            await self.coordinator.async_request_refresh()

    @callback
    def _handle_manual_refresh(self) -> None:
        """Apply a manual update while fallback polling is inactive."""
        if (
            self.hass is None
            or not self.enabled
            or not self.coordinator.last_update_success
        ):
            return
        if not self._fallback:
            self._apply_snapshot(
                self._cached_fields,
                self.coordinator.data,
                self.coordinator.last_refresh_started_at,
            )

    @callback
    def _rehydrate(self, data: dict[str, Any], connected_at: float) -> bool:
        """Retry only the fields still missing a current reading."""
        self._pending = self._apply_snapshot(self._pending, data, connected_at)
        return not self._pending

    @callback
    def _apply_snapshot(
        self, fields: list[_StreamValue], data: dict[str, Any], since: float
    ) -> list[_StreamValue]:
        """Publish related values together after checking each timestamp."""
        pending = []
        for state in fields:
            if state.apply_snapshot(data, since):
                state.available = True
            else:
                pending.append(state)
        if len(pending) < len(fields) or (self._needs_polling and data):
            self._handle_vehicle_update()
        return pending

    @callback
    def _handle_frame(self, name: str, states: list[_StreamValue], value: Any) -> None:
        """Publish related values such as latitude and longitude together."""
        stream = self.vehicle.stream_vehicle
        if stream is None:
            return
        metadata = stream.last_metadata or {}
        is_resend = bool(metadata.get("isResend"))
        created_at = metadata.get("createdAt")
        parsed = (
            dt_util.parse_datetime(created_at) if isinstance(created_at, str) else None
        )
        frame_ts = parsed.timestamp() * 1000 if parsed and parsed.tzinfo else None
        changed = False
        for state in states:
            if state.apply_frame(name, value, frame_ts, is_resend):
                changed = True
        if changed:
            self._handle_vehicle_update()
            if not is_resend and self.vehicle.on_live_update is not None:
                self.vehicle.on_live_update()

    @callback
    def _stop_polling(self) -> None:
        """Stop consuming coordinator updates when telemetry resumes."""
        if self._poll_unsub is not None:
            self._poll_unsub()
            self._poll_unsub = None
        if self._disconnect_unsub is not None:
            self._disconnect_unsub()
            self._disconnect_unsub = None

    @callback
    def _handle_connection(self, connected: bool) -> None:
        """Update availability on stream connection changes with a grace period."""
        if connected:
            self._pending = self._cached_fields
            self._fallback = False
            self._stop_polling()
            return

        if (
            self._disconnect_unsub is None
            and not self._fallback
            and not self.hass.is_stopping
        ):
            self._pending = []
            self._poll_received = False
            if self._cached_fields and not self._needs_polling:
                self._poll_unsub = self.coordinator.async_add_listener(
                    self._handle_poll
                )
            self._disconnect_unsub = async_call_later(
                self.hass,
                STREAM_DISCONNECT_GRACE_PERIOD,
                self._start_polling,
            )

    @callback
    def _start_polling(self, _now: datetime) -> None:
        """Use the latest poll received during the outage once the grace period ends."""
        self._disconnect_unsub = None
        if not self.hass.is_stopping:
            self._fallback = True
            self._apply_poll()

    @callback
    def _handle_poll(self) -> None:
        """Update unstreamed attributes and track polls during an outage."""
        self._poll_received = True
        if self._fallback:
            self._apply_poll()
        elif self._needs_polling and (
            not self._pending or not self.coordinator.last_update_success
        ):
            # During recovery _rehydrate publishes both sources together.
            self._handle_vehicle_update()

    @callback
    def _apply_poll(self) -> None:
        """Fall back to fresh cached readings while disconnected."""
        data = (
            self.coordinator.data
            if self._poll_received and self.coordinator.last_update_success
            else None
        )
        for state in self._streams.values():
            if data is None or state.field.stream_only:
                state.available = False
            else:
                state.poll(data)
        self._handle_vehicle_update()

    async def run(
        self,
        command: Callable[..., Awaitable[dict[str, Any]]] | Awaitable[dict[str, Any]],
        *,
        updates: dict[str, Any] | None = None,
        **kargs: Any,
    ) -> None:
        """Run a command, preserving live updates to each affected field."""
        self._command_sequence += 1
        sequence = self._command_sequence
        before = self.coordinator.data
        live_before = {key: state.live_updates for key, state in self._streams.items()}
        if not isawaitable(command):
            command = command(
                session=self.coordinator.session,
                vin=self.vin,
                api_key=self.coordinator.api_key,
                **kargs,
            )
        await handle_vehicle_command(
            command, name=getattr(self, "name", self.entity_id)
        )
        if updates:
            for key, value in updates.items():
                if sequence < self._last_successful_command.get(key, 0):
                    continue
                self._last_successful_command[key] = sequence
                if state := self._streams.get(key):
                    if state.live_updates == live_before[key]:
                        state.command_completed(value, before)
                else:
                    self.coordinator.data[key] = value
            self._handle_vehicle_update()


class TessieEnergyEntity(TessieBaseEntity):
    """Parent class for Tessie energy site entities."""

    def __init__(
        self,
        data: TessieEnergyData,
        coordinator: TessieEnergySiteInfoCoordinator | TessieEnergySiteLiveCoordinator,
        key: str,
        data_key: str | None = None,
    ) -> None:
        """Initialize common aspects of a Tessie energy site entity."""
        self.api = data.api
        self._attr_unique_id = f"{data.id}-{key}"
        self._attr_device_info = data.device

        super().__init__(coordinator, key, data_key)


class TessieEnergyHistoryEntity(TessieBaseEntity):
    """Parent class for Tessie energy site history entities."""

    def __init__(
        self,
        data: TessieEnergyData,
        key: str,
        data_key: str | None = None,
    ) -> None:
        """Initialize common aspects of a Tessie energy history entity."""
        self.api = data.api
        self._attr_unique_id = f"{data.id}-{key}"
        self._attr_device_info = data.device
        assert data.history_coordinator
        super().__init__(data.history_coordinator, key, data_key)


class TessieWallConnectorEntity(TessieBaseEntity):
    """Parent class for Tessie wall connector entities."""

    def __init__(
        self,
        data: TessieEnergyData,
        din: str,
        key: str,
        data_key: str | None = None,
    ) -> None:
        """Initialize common aspects of a Teslemetry entity."""
        self.din = din
        self._attr_unique_id = f"{data.id}-{din}-{key}"
        assert data.live_coordinator
        self._attr_device_info = DeviceInfo(
            identifiers={(DOMAIN, din)},
            manufacturer="Tesla",
            name="Wall Connector",
            via_device_id=dr.async_get_device_id_by_identifier(
                data.live_coordinator.hass,
                (DOMAIN, str(data.id)),
                config_entry_id=data.live_coordinator.config_entry.entry_id,
            ),
            serial_number=din.rsplit("-", maxsplit=1)[-1],
        )
        super().__init__(data.live_coordinator, key, data_key)

    @property
    @override
    def _value(self) -> int:
        """Return a specific wall connector value from coordinator data."""
        return (
            self.coordinator.data.get("wall_connectors", {})
            .get(self.din, {})
            .get(self.key)
        )
