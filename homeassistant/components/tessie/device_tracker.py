"""Device Tracker platform for Tessie integration."""

from typing import ClassVar, override

from homeassistant.components.device_tracker import TrackerEntity
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddConfigEntryEntitiesCallback
from homeassistant.helpers.typing import StateType

from . import TessieConfigEntry
from .entity import TessieEntity
from .models import TessieVehicleData
from .telemetry import TessieStreamField, stream_float, stream_round

PARALLEL_UPDATES = 0


async def async_setup_entry(
    hass: HomeAssistant,
    entry: TessieConfigEntry,
    async_add_entities: AddConfigEntryEntitiesCallback,
) -> None:
    """Set up the Tessie device tracker platform from a config entry."""
    data = entry.runtime_data

    async_add_entities(
        klass(vehicle)
        for klass in (
            TessieDeviceTrackerLocationEntity,
            TessieDeviceTrackerRouteEntity,
        )
        for vehicle in data.vehicles
    )


class TessieDeviceTrackerEntity(TessieEntity, TrackerEntity):
    """Base class for Tessie Tracker Entities."""

    fields: ClassVar[dict[str, TessieStreamField]]

    def __init__(
        self,
        vehicle: TessieVehicleData,
    ) -> None:
        """Initialize the device tracker."""
        super().__init__(vehicle, self.key, self.data_key, stream_fields=self.fields)


class TessieDeviceTrackerLocationEntity(TessieDeviceTrackerEntity):
    """Vehicle Location Device Tracker Class."""

    key = "location"
    data_key = "drive_state_latitude"
    fields = {
        "drive_state_latitude": TessieStreamField(
            "Location", stream_float, member="latitude"
        ),
        "drive_state_longitude": TessieStreamField(
            "Location", stream_float, member="longitude"
        ),
        "drive_state_heading": TessieStreamField(
            "GpsHeading", lambda value: stream_round(value, 0)
        ),
        "drive_state_speed": TessieStreamField(
            "VehicleSpeed", lambda value: stream_round(value, 0), nullable=True
        ),
    }

    @property
    @override
    def longitude(self) -> float | None:
        """Return the longitude of the device tracker."""
        return self.get("drive_state_longitude")

    @property
    @override
    def latitude(self) -> float | None:
        """Return the latitude of the device tracker."""
        return self._value

    @property
    @override
    def extra_state_attributes(self) -> dict[str, StateType] | None:
        """Return device state attributes."""
        return {
            "heading": self.get("drive_state_heading"),
            "speed": self.get("drive_state_speed"),
        }


class TessieDeviceTrackerRouteEntity(TessieDeviceTrackerEntity):
    """Vehicle Navigation Device Tracker Class."""

    key = "route"
    data_key = "drive_state_active_route_latitude"
    fields = {
        "drive_state_active_route_latitude": TessieStreamField(
            "DestinationLocation", stream_float, member="latitude", nullable=True
        ),
        "drive_state_active_route_longitude": TessieStreamField(
            "DestinationLocation", stream_float, member="longitude", nullable=True
        ),
    }

    @property
    @override
    def longitude(self) -> float | None:
        """Return the longitude of the device tracker."""
        return self.get("drive_state_active_route_longitude")

    @property
    @override
    def latitude(self) -> float | None:
        """Return the latitude of the device tracker."""
        return self._value
