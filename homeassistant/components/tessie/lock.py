"""Lock platform for Tessie integration."""

from typing import Any, override

from tessie_api import lock, open_unlock_charge_port, unlock

from homeassistant.components.lock import LockEntity
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import ServiceValidationError
from homeassistant.helpers.entity_platform import AddConfigEntryEntitiesCallback

from . import TessieConfigEntry
from .const import DOMAIN, TessieChargeCableLockStates
from .entity import TessieEntity, TessieStreamField
from .models import TessieVehicleData

PARALLEL_UPDATES = 0

ENGAGED_LATCH_VALUES = frozenset(
    {TessieChargeCableLockStates.ENGAGED, "ChargePortLatchEngaged"}
)
DISENGAGED_LATCH_VALUES = frozenset(
    {
        TessieChargeCableLockStates.DISENGAGED,
        "Blocking",
        "ChargePortLatchDisengaged",
        "ChargePortLatchBlocking",
    }
)


def _parse_locked(value: Any) -> bool | None:
    """Parse a streamed or snapshot Locked value."""
    return value if isinstance(value, bool) else None


def _parse_latch(value: Any) -> TessieChargeCableLockStates | None:
    """Parse a streamed or snapshot ChargePortLatch value."""
    if not isinstance(value, str):
        return None
    if value in ENGAGED_LATCH_VALUES:
        return TessieChargeCableLockStates.ENGAGED
    if value in DISENGAGED_LATCH_VALUES:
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
        super().__init__(
            vehicle,
            "vehicle_state_locked",
            stream_fields={
                "vehicle_state_locked": TessieStreamField(
                    "Locked", _parse_locked, _parse_locked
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
        await self.run(lock, updates={self.key: True})

    @override
    async def async_unlock(self, **kwargs: Any) -> None:
        """Set new value."""
        await self.run(unlock, updates={self.key: False})


class TessieCableLockEntity(TessieEntity, LockEntity):
    """Cable Lock entity for Tessie."""

    def __init__(
        self,
        vehicle: TessieVehicleData,
    ) -> None:
        """Initialize the cable lock."""
        super().__init__(
            vehicle,
            "charge_state_charge_port_latch",
            stream_fields={
                "charge_state_charge_port_latch": TessieStreamField(
                    "ChargePortLatch", _parse_latch, _parse_latch
                )
            },
        )

    @property
    @override
    def is_locked(self) -> bool | None:
        """Return the state of the Lock."""
        if self._value is None and self.vehicle.streams_fields("ChargePortLatch"):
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
        await self.run(
            open_unlock_charge_port,
            updates={self.key: TessieChargeCableLockStates.DISENGAGED},
        )
