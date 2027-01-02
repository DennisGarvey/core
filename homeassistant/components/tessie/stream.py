"""Recover vehicle state and manage the outage grace period per vehicle."""

import asyncio
from datetime import datetime
import logging
import time
from typing import TYPE_CHECKING, Any

from tesla_fleet_api.tessie import TessieStreamVehicle

from homeassistant.core import CALLBACK_TYPE, HomeAssistant, callback
from homeassistant.helpers.event import async_call_later

from .const import STREAM_DISCONNECT_GRACE_PERIOD
from .models import TessieVehicleData

if TYPE_CHECKING:
    from . import TessieConfigEntry

_LOGGER = logging.getLogger(__name__)


class VehicleStreamRecovery:
    """Refresh /state when a vehicle's stream connects and log prolonged outages."""

    def __init__(
        self,
        hass: HomeAssistant,
        entry: TessieConfigEntry,
        vehicle: TessieVehicleData,
        stream: TessieStreamVehicle,
    ) -> None:
        """Initialize the vehicle stream rehydrator."""
        self._hass = hass
        self._entry = entry
        self._vehicle = vehicle
        self._stream_vehicle = stream
        self._vehicle_name = vehicle.device.name or vehicle.vin
        self._rehydrate_task: asyncio.Task[None] | None = None
        self._retry_unsub: CALLBACK_TYPE | None = None
        self._disconnect_timer_unsub: CALLBACK_TYPE | None = None
        self._pending_connected_at: float | None = None
        self._unavailable_logged = False
        self._unloaded = False

        entry.async_on_unload(stream.listen_connection(self._on_connection))
        entry.async_on_unload(self._cancel_on_unload)
        self._on_connection(stream.connected)

    def _clear_retry(self) -> None:
        self._vehicle.on_live_update = None
        if self._retry_unsub is not None:
            self._retry_unsub()
            self._retry_unsub = None

    def _cancel_disconnect_timer(self) -> None:
        if self._disconnect_timer_unsub is not None:
            self._disconnect_timer_unsub()
            self._disconnect_timer_unsub = None

    @callback
    def _on_disconnect_timeout(self, _now: datetime) -> None:
        self._disconnect_timer_unsub = None
        if self._hass.is_stopping:
            return
        for listener in tuple(self._vehicle.outage_listeners):
            listener()
        self._unavailable_logged = True
        _LOGGER.info(
            "Tessie telemetry stream for %s is unavailable",
            self._vehicle_name,
        )

    async def _async_rehydrate_loop(self) -> None:
        coordinator = self._vehicle.data_coordinator
        pending = self._vehicle.pending_recovery
        while self._pending_connected_at is not None and pending:
            connected_at = self._pending_connected_at
            self._pending_connected_at = None
            await coordinator.async_refresh()
            if self._unloaded or not self._stream_vehicle.connected:
                return
            if self._pending_connected_at is None:
                self._recover(connected_at)
                return

    def _recover(self, connected_at: float) -> None:
        """Retry incomplete fields until a live reading or a fresh poll arrives."""
        coordinator = self._vehicle.data_coordinator
        pending = self._vehicle.pending_recovery

        def _notify(data: dict[str, Any]) -> None:
            for listener in tuple(pending):
                if listener(data, connected_at):
                    pending.discard(listener)
            if not pending:
                self._clear_retry()

        @callback
        def _on_coordinator_update() -> None:
            if coordinator.last_update_success:
                _notify(coordinator.data)

        @callback
        def _on_retry_finished() -> None:
            # Consecutive failures don't notify coordinator listeners.
            if (
                not coordinator.last_update_success
                and self._vehicle.on_live_update is _on_live_update
            ):
                _on_live_update()

        @callback
        def _on_live_update() -> None:
            if not coordinator.async_on_refresh_finished(_on_retry_finished):
                _notify({})

        _notify(coordinator.data if coordinator.last_update_success else {})
        if pending:
            self._vehicle.on_live_update = _on_live_update
            self._retry_unsub = coordinator.async_add_listener(_on_coordinator_update)

    def _cancel_on_unload(self) -> None:
        self._unloaded = True
        self._pending_connected_at = None
        self._clear_retry()
        self._cancel_disconnect_timer()
        if self._rehydrate_task is not None:
            self._rehydrate_task.cancel()

    @callback
    def _on_connection(self, connected: bool) -> None:
        self._clear_retry()
        self._cancel_disconnect_timer()
        if not connected:
            self._pending_connected_at = None
            if not self._unavailable_logged and not self._hass.is_stopping:
                self._disconnect_timer_unsub = async_call_later(
                    self._hass,
                    STREAM_DISCONNECT_GRACE_PERIOD,
                    self._on_disconnect_timeout,
                )
            return

        if self._unavailable_logged:
            self._unavailable_logged = False
            _LOGGER.info(
                "Tessie telemetry stream for %s is back online",
                self._vehicle_name,
            )
        self._pending_connected_at = time.monotonic()
        if self._rehydrate_task is None or self._rehydrate_task.done():
            self._rehydrate_task = self._entry.async_create_background_task(
                self._hass,
                self._async_rehydrate_loop(),
                f"tessie_rehydrate_{self._vehicle.vin}",
                # Let every entity register its pending fields first.
                eager_start=False,
            )
