"""Tessie parent entity class."""

from abc import abstractmethod
from collections.abc import Awaitable, Mapping
from functools import partial
from typing import Any, override

from homeassistant.core import CALLBACK_TYPE, callback
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers.device_registry import DeviceInfo
from homeassistant.helpers.entity import Entity
from homeassistant.helpers.update_coordinator import CoordinatorEntity
from homeassistant.util import dt as dt_util

from .const import DOMAIN
from .coordinator import (
    TessieEnergyHistoryCoordinator,
    TessieEnergySiteInfoCoordinator,
    TessieEnergySiteLiveCoordinator,
    TessieStateUpdateCoordinator,
)
from .helpers import handle_vehicle_command
from .models import TessieEnergyData, TessieVehicleData
from .telemetry import StreamValue, TessieStreamField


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


class TessieEntity(Entity):
    """Vehicle entity using the shared coordinator and configured telemetry fields."""

    _attr_has_entity_name = True
    _attr_should_poll = False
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
        self.key = key
        self.data_key = data_key or key
        self._attr_translation_key = key
        self._attr_unique_id = f"{vehicle.vin}-{key}"
        self._attr_device_info = vehicle.device
        fields = stream_fields or {}
        self._streams = {
            name: StreamValue(self.coordinator, name, field)
            for name, field in fields.items()
            if field.supported(vehicle)
        }
        self._cached_fields = [
            state for state in self._streams.values() if not state.field.stream_only
        ]
        self._last_successful_command: dict[str, int] = {}
        self._pending: list[StreamValue] = []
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
        return super().available and all(
            state.available for state in self._streams.values()
        )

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
        if not self._streams:
            return
        stream = self.vehicle.stream.get_vehicle(self.vehicle.vin)
        self.vehicle.outage_listeners.add(self._start_polling)
        self.async_on_remove(self._remove_stream_listeners)
        signals: dict[str, list[StreamValue]] = {}
        for state in self._streams.values():
            for name in state.field.names:
                signals.setdefault(name, []).append(state)
        for name, states in signals.items():
            self.async_on_remove(
                stream.listen_field(name, partial(self._handle_frame, name, states))
            )
        self.async_on_remove(stream.listen_connection(self._handle_connection))
        self._handle_connection(stream.connected)

    @callback
    def _remove_stream_listeners(self) -> None:
        """Release pending vehicle reads when this entity is disabled."""
        self._stop_polling()
        self.vehicle.outage_listeners.discard(self._start_polling)
        if self._cached_fields:
            self.coordinator.async_cancel_snapshot(self._handle_manual_refresh)
        if self._rehydrate in self.vehicle.pending_recovery:
            self.vehicle.pending_recovery.remove(self._rehydrate)
            if self.vehicle.on_live_update is not None:
                self.vehicle.on_live_update()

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
            self.hass is not None
            and self.enabled
            and self.coordinator.last_update_success
            and not self._fallback
        ):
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
        self, fields: list[StreamValue], data: dict[str, Any], since: float
    ) -> list[StreamValue]:
        """Publish related values together after checking each timestamp."""
        pending = []
        for state in fields:
            # A conflicting snapshot can leave a partial poll's gap unfilled.
            if state.apply_snapshot(data, since) and (
                state.value is not None or state.field.nullable
            ):
                state.available = True
            else:
                pending.append(state)
        if len(pending) < len(fields) or (self._needs_polling and data):
            self._handle_vehicle_update()
        return pending

    @callback
    def _handle_frame(self, name: str, states: list[StreamValue], value: Any) -> None:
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

    @callback
    def _handle_connection(self, connected: bool) -> None:
        """Update availability on stream connection changes with a grace period."""
        if connected:
            self._pending = self._cached_fields
            if self._pending:
                self.vehicle.pending_recovery.add(self._rehydrate)
            self._fallback = False
            self._stop_polling()
            for state in self._streams.values():
                if (
                    state.field.stream_only
                    and not state.live_updates
                    and not state.available
                ):
                    state.available = True
                    self._handle_vehicle_update()
            return

        self.vehicle.pending_recovery.discard(self._rehydrate)
        self._pending = []
        self._poll_received = False
        if (
            self._cached_fields
            and not self._needs_polling
            and not self.hass.is_stopping
        ):
            self._poll_unsub = self.coordinator.async_add_listener(self._handle_poll)

    @callback
    def _start_polling(self) -> None:
        """Use the latest poll once the vehicle's grace period ends."""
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
        command: Awaitable[dict[str, Any]],
        *,
        updates: dict[str, Any] | None = None,
    ) -> None:
        """Run a command, preserving live updates to each affected field."""
        self._command_sequence += 1
        sequence = self._command_sequence
        live_before = {
            key: state.command_started(sequence)
            for key, state in self._streams.items()
            if updates and key in updates
        }
        try:
            await handle_vehicle_command(
                command, self.name if isinstance(self.name, str) else self.entity_id
            )
        finally:
            snapshots = {
                key: self._streams[key].command_finished(sequence)
                for key in live_before
            }
        if updates:
            for key, value in updates.items():
                if sequence < self._last_successful_command.get(key, 0):
                    continue
                self._last_successful_command[key] = sequence
                if state := self._streams.get(key):
                    if state.live_updates == live_before[key]:
                        state.command_completed(value, snapshots[key])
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
        """Initialize common aspects of a Tessie wall connector entity."""
        self.din = din
        serial = din.rsplit("-", maxsplit=1)[-1]
        self._attr_unique_id = f"{data.id}-{din}-{key}"
        assert data.live_coordinator
        self._attr_device_info = DeviceInfo(
            identifiers={(DOMAIN, din)},
            manufacturer="Tesla",
            name=f"Wall Connector {serial}",
            via_device_id=dr.async_get_device_id_by_identifier(
                data.live_coordinator.hass,
                (DOMAIN, str(data.id)),
                config_entry_id=data.live_coordinator.config_entry.entry_id,
            ),
            serial_number=serial,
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
