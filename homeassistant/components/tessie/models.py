"""The Tessie integration models."""

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from tesla_fleet_api.tessie import (
    EnergySite,
    TessieStream,
    TessieStreamVehicle,
    Vehicle,
)

from homeassistant.core import CALLBACK_TYPE
from homeassistant.helpers.device_registry import DeviceInfo

from .coordinator import (
    TessieEnergyHistoryCoordinator,
    TessieEnergySiteInfoCoordinator,
    TessieEnergySiteLiveCoordinator,
    TessieStateUpdateCoordinator,
)


@dataclass
class TessieData:
    """Data for the Tessie integration."""

    vehicles: list[TessieVehicleData]
    energysites: list[TessieEnergyData]


@dataclass
class TessieEnergyData:
    """Data for a Energy Site in the Tessie integration."""

    api: EnergySite
    live_coordinator: TessieEnergySiteLiveCoordinator | None
    info_coordinator: TessieEnergySiteInfoCoordinator
    history_coordinator: TessieEnergyHistoryCoordinator | None
    id: int
    device: DeviceInfo


type RehydrateListener = Callable[[dict[str, Any], float], bool]


@dataclass
class TessieVehicleData:
    """Data for a Tessie vehicle."""

    api: Vehicle
    data_coordinator: TessieStateUpdateCoordinator
    device: DeviceInfo
    vin: str
    stream: TessieStream
    outage_listeners: set[CALLBACK_TYPE] = field(default_factory=set)
    streamed_fields: frozenset[str] = field(default_factory=frozenset)
    pending_recovery: set[RehydrateListener] = field(default_factory=set)
    on_live_update: CALLBACK_TYPE | None = None

    @property
    def stream_vehicle(self) -> TessieStreamVehicle | None:
        """Return the connection only if an entity subscribed to this vehicle."""
        return self.stream.vehicles.get(self.vin)

    def streams_fields(self, *fields: str) -> bool:
        """Return True if Fleet Telemetry streams all given fields for this vehicle."""
        return self.streamed_fields.issuperset(fields)
