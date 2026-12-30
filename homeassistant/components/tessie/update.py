"""Update platform for Tessie integration."""

from typing import Any, override

from homeassistant.components.update import UpdateEntity, UpdateEntityFeature
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddConfigEntryEntitiesCallback

from . import TessieConfigEntry
from .const import TessieUpdateStatus
from .entity import TessieEntity
from .models import TessieVehicleData
from .telemetry import TessieStreamField, stream_int

PARALLEL_UPDATES = 0


def _update_status(values: dict[str, Any]) -> str:
    """An active installation takes precedence over the availability flag."""
    if values.get("SoftwareUpdateInProgress"):
        return TessieUpdateStatus.INSTALLING
    if values.get("SoftwareUpdateAvailable"):
        return TessieUpdateStatus.AVAILABLE
    return ""


async def async_setup_entry(
    hass: HomeAssistant,
    entry: TessieConfigEntry,
    async_add_entities: AddConfigEntryEntitiesCallback,
) -> None:
    """Set up the Tessie Update platform from a config entry."""
    data = entry.runtime_data

    async_add_entities(TessieUpdateEntity(vehicle) for vehicle in data.vehicles)


class TessieUpdateEntity(TessieEntity, UpdateEntity):
    """Tessie Updates entity."""

    _attr_supported_features = UpdateEntityFeature.PROGRESS

    def __init__(
        self,
        vehicle: TessieVehicleData,
    ) -> None:
        """Initialize the Update."""
        super().__init__(
            vehicle,
            "update",
            "vehicle_state_software_update_status",
            stream_fields={
                "vehicle_state_car_version": TessieStreamField(
                    "Version",
                    lambda value: value if isinstance(value, str) and value else None,
                ),
                "vehicle_state_software_update_status": TessieStreamField(
                    ("SoftwareUpdateAvailable", "SoftwareUpdateInProgress"),
                    _update_status,
                ),
                "vehicle_state_software_update_version": TessieStreamField(
                    "SoftwareUpdateVersion",
                    lambda value: (
                        value.split(" ")[0] if isinstance(value, str) else None
                    ),
                    nullable=True,
                ),
                "vehicle_state_software_update_install_perc": TessieStreamField(
                    "SoftwareUpdateInstallationPercentComplete",
                    stream_int,
                    nullable=True,
                ),
            },
        )

    @property
    @override
    def supported_features(self) -> UpdateEntityFeature:
        """Flag supported features."""
        if self._value in (
            TessieUpdateStatus.AVAILABLE,
            TessieUpdateStatus.SCHEDULED,
        ):
            return self._attr_supported_features | UpdateEntityFeature.INSTALL
        return self._attr_supported_features

    @property
    @override
    def installed_version(self) -> str:
        """Return the current app version."""
        # Discard build from version number
        return (self.get("vehicle_state_car_version") or "").split(" ")[0]

    @property
    @override
    def latest_version(self) -> str | None:
        """Return the latest version."""
        if self._value in (
            TessieUpdateStatus.AVAILABLE,
            TessieUpdateStatus.SCHEDULED,
            TessieUpdateStatus.INSTALLING,
            TessieUpdateStatus.DOWNLOADING,
            TessieUpdateStatus.WIFI_WAIT,
        ):
            return self.get("vehicle_state_software_update_version")
        return self.installed_version

    @property
    @override
    def in_progress(self) -> bool:
        """Update installation progress."""
        return self._value == TessieUpdateStatus.INSTALLING

    @property
    @override
    def update_percentage(self) -> int | None:
        """Update installation progress."""
        if self._value == TessieUpdateStatus.INSTALLING:
            return self.get("vehicle_state_software_update_install_perc")
        return None

    @property
    @override
    def release_url(self) -> str | None:
        """URL to the full release notes of the latest version available."""
        if self.latest_version is None:
            return None
        return f"https://stats.tessie.com/versions/{self.latest_version}"

    @override
    async def async_install(
        self, version: str | None, backup: bool, **kwargs: Any
    ) -> None:
        """Install an update."""
        await self.run(
            self.api.tessie_schedule_software_update(in_seconds=0),
            updates={
                "vehicle_state_software_update_status": TessieUpdateStatus.INSTALLING
            },
        )
