"""Test the Tessie select platform."""

from copy import deepcopy
from unittest.mock import AsyncMock, patch

from freezegun.api import FrozenDateTimeFactory
import pytest
from syrupy.assertion import SnapshotAssertion
from tesla_fleet_api.const import EnergyExportMode, EnergyOperationMode
from tesla_fleet_api.exceptions import InvalidRequest, UnsupportedVehicle

from homeassistant.components.select import (
    DOMAIN as SELECT_DOMAIN,
    SelectService,
    SelectServiceArgument,
)
from homeassistant.components.tessie.const import (
    TessieSeatCoolerOptions,
    TessieSeatHeaterOptions,
)
from homeassistant.const import STATE_UNKNOWN, Platform, TargetKey
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import entity_registry as er

from .common import TEST_RESPONSE, assert_entities, setup_platform
from .streaming import advance_clock


async def test_select(
    hass: HomeAssistant, snapshot: SnapshotAssertion, entity_registry: er.EntityRegistry
) -> None:
    """Tests that the select entities are correct."""

    entry = await setup_platform(hass, [Platform.SELECT])

    assert_entities(hass, entry.entry_id, entity_registry, snapshot)

    # Test changing select
    entity_id = "select.test_seat_heater_left"
    with patch(
        "tesla_fleet_api.tessie.Vehicle.set_seat_heat",
        return_value=TEST_RESPONSE,
    ) as mock_set:
        await hass.services.async_call(
            SELECT_DOMAIN,
            SelectService.SELECT_OPTION,
            {
                TargetKey.ENTITY_ID: [entity_id],
                SelectServiceArgument.OPTION: TessieSeatHeaterOptions.LOW,
            },
            blocking=True,
        )
        mock_set.assert_awaited_once_with(seat="front_left", level=1)
    assert hass.states.get(entity_id) == snapshot(name=SelectService.SELECT_OPTION)

    # Test site operation mode
    entity_id = "select.energy_site_operation_mode"
    with patch(
        "tesla_fleet_api.tessie.EnergySite.operation",
        return_value=TEST_RESPONSE,
    ) as call:
        await hass.services.async_call(
            SELECT_DOMAIN,
            SelectService.SELECT_OPTION,
            {
                TargetKey.ENTITY_ID: entity_id,
                SelectServiceArgument.OPTION: EnergyOperationMode.AUTONOMOUS.value,
            },
            blocking=True,
        )
        assert (state := hass.states.get(entity_id))
        assert state.state == EnergyOperationMode.AUTONOMOUS.value
        call.assert_called_once()

    # Test site export mode
    entity_id = "select.energy_site_allow_export"
    with patch(
        "tesla_fleet_api.tessie.EnergySite.grid_import_export",
        return_value=TEST_RESPONSE,
    ) as call:
        await hass.services.async_call(
            SELECT_DOMAIN,
            SelectService.SELECT_OPTION,
            {
                TargetKey.ENTITY_ID: entity_id,
                SelectServiceArgument.OPTION: EnergyExportMode.BATTERY_OK.value,
            },
            blocking=True,
        )
        assert (state := hass.states.get(entity_id))
        assert state.state == EnergyExportMode.BATTERY_OK.value
        call.assert_called_once()

    # Test changing select
    entity_id = "select.test_seat_cooler_left"
    with patch(
        "tesla_fleet_api.tessie.Vehicle.set_seat_cool",
        return_value=TEST_RESPONSE,
    ) as mock_set:
        await hass.services.async_call(
            SELECT_DOMAIN,
            SelectService.SELECT_OPTION,
            {
                TargetKey.ENTITY_ID: [entity_id],
                SelectServiceArgument.OPTION: TessieSeatCoolerOptions.LOW,
            },
            blocking=True,
        )
        mock_set.assert_awaited_once_with(seat="front_left", level=1)


async def test_errors(hass: HomeAssistant) -> None:
    """Test vehicle and energy select command errors."""

    await setup_platform(hass, [Platform.SELECT])

    invalid_request = InvalidRequest()
    with (
        patch(
            "tesla_fleet_api.tessie.Vehicle.set_seat_heat",
            side_effect=invalid_request,
        ) as mock_set,
        pytest.raises(HomeAssistantError) as error,
    ):
        await hass.services.async_call(
            SELECT_DOMAIN,
            SelectService.SELECT_OPTION,
            {
                TargetKey.ENTITY_ID: ["select.test_seat_heater_left"],
                SelectServiceArgument.OPTION: TessieSeatHeaterOptions.LOW,
            },
            blocking=True,
        )
    mock_set.assert_awaited_once_with(seat="front_left", level=1)
    assert error.value.__cause__ == invalid_request
    assert error.value.translation_domain == "tessie"
    assert error.value.translation_key == "command_failed"

    # Test changing energy select with unknown error
    with (
        patch(
            "tesla_fleet_api.tessie.EnergySite.operation",
            side_effect=UnsupportedVehicle,
        ) as mock_set,
        pytest.raises(HomeAssistantError) as error,
    ):
        await hass.services.async_call(
            SELECT_DOMAIN,
            SelectService.SELECT_OPTION,
            {
                TargetKey.ENTITY_ID: ["select.energy_site_operation_mode"],
                SelectServiceArgument.OPTION: EnergyOperationMode.AUTONOMOUS.value,
            },
            blocking=True,
        )
    mock_set.assert_called_once()
    assert isinstance(error.value.__cause__, UnsupportedVehicle)


@pytest.mark.parametrize("level", [None, -1, 4])
async def test_unknown_seat_levels(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    mock_get_state: AsyncMock,
    level: int | None,
) -> None:
    """A missing or invalid seat level should clear the previous selection."""
    await setup_platform(hass, [Platform.SELECT])
    state = deepcopy(mock_get_state.return_value)
    state["climate_state"]["seat_heater_left"] = level
    del state["climate_state"]["seat_fan_front_left"]
    mock_get_state.return_value = state
    await advance_clock(hass, freezer)
    assert hass.states.get("select.test_seat_heater_left").state == STATE_UNKNOWN
    assert hass.states.get("select.test_seat_cooler_left").state == STATE_UNKNOWN
