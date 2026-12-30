"""Lock platform for Tessie integration."""

import asyncio
from typing import Any, override

from homeassistant.components.lock import LockEntity
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import ServiceValidationError
from homeassistant.helpers.entity_platform import AddConfigEntryEntitiesCallback

from . import TessieConfigEntry
from .const import DOMAIN, STREAM_FIELD_CHARGE_PORT_LATCH, TessieChargeCableLockStates
from .entity import TessieEntity
from .helpers import stream_bool
from .models import TessieVehicleData
from .telemetry import TessieStreamField

PARALLEL_UPDATES = 0


def _parse_latch(value: Any) -> TessieChargeCableLockStates | None:
    """Parse a streamed or snapshot ChargePortLatch value."""
    if not isinstance(value, str):
        return None
    latch = value.removeprefix(STREAM_FIELD_CHARGE_PORT_LATCH)
    if latch == TessieChargeCableLockStates.ENGAGED:
        return TessieChargeCableLockStates.ENGAGED
    if latch in (TessieChargeCableLockStates.DISENGAGED, "Blocking"):
        return TessieChargeCableLockStates.DISENGAGED
    return None


async def async_setup_entry(
    hass: HomeAssistant,
    entry: TessieConfigEntry,
    async_add_entities: AddConfigEntryEntitiesCallback,
) -> None:
    """Set up the Tessie lock platform from a config entry."""
    data = entry.runtime_data

    async_add_entities(
        entity(vehicle)
        for vehicle in data.vehicles
        for entity in (TessieLockEntity, TessieCableLockEntity)
    )


class TessieLockEntity(TessieEntity, LockEntity):
    """Lock entity for Tessie."""

    def __init__(
        self,
        vehicle: TessieVehicleData,
    ) -> None:
        """Initialize the lock."""
        self._command_lock = asyncio.Lock()
        super().__init__(
            vehicle,
            "vehicle_state_locked",
            stream_fields={
                "vehicle_state_locked": TessieStreamField(
                    "Locked", stream_bool, stream_bool
                )
            },
        )

    @property
    @override
    def is_locked(self) -> bool | None:
        """Return the state of the Lock."""
        return self._value

    @override
    async def async_lock(self, **kwargs: Any) -> None:
        """Set new value."""
        async with self._command_lock:
            await self.run(self.api.lock(), updates={self.key: True})

    @override
    async def async_unlock(self, **kwargs: Any) -> None:
        """Set new value."""
        async with self._command_lock:
            await self.run(self.api.unlock(), updates={self.key: False})


class TessieCableLockEntity(TessieEntity, LockEntity):
    """Cable Lock entity for Tessie."""

    def __init__(
        self,
        vehicle: TessieVehicleData,
    ) -> None:
        """Initialize the cable lock."""
        self._command_lock = asyncio.Lock()
        super().__init__(
            vehicle,
            "charge_state_charge_port_latch",
            stream_fields={
                "charge_state_charge_port_latch": TessieStreamField(
                    STREAM_FIELD_CHARGE_PORT_LATCH, _parse_latch, _parse_latch
                )
            },
        )

    @property
    @override
    def is_locked(self) -> bool | None:
        """Return the state of the Lock."""
        if self._value is None and self.vehicle.streams_fields(
            STREAM_FIELD_CHARGE_PORT_LATCH
        ):
            return None
        return self._value == TessieChargeCableLockStates.ENGAGED

    @override
    async def async_lock(self, **kwargs: Any) -> None:
        """Charge cable Lock cannot be manually locked."""
        raise ServiceValidationError(
            translation_domain=DOMAIN,
            translation_key="no_cable",
        )

    @override
    async def async_unlock(self, **kwargs: Any) -> None:
        """Unlock charge cable lock."""
        async with self._command_lock:
            await self.run(
                self.api.open_charge_port(),
                updates={self.key: TessieChargeCableLockStates.DISENGAGED},
            )
