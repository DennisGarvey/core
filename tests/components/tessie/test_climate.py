"""Test the Tessie climate platform."""

from unittest.mock import AsyncMock, patch

import pytest
from syrupy.assertion import SnapshotAssertion
from tesla_fleet_api.exceptions import InvalidRequest

from homeassistant.components.climate import (
    DOMAIN as CLIMATE_DOMAIN,
    ClimateEntityStateAttribute,
    ClimateService,
    ClimateServiceArgument,
    HVACMode,
)
from homeassistant.components.tessie.const import TessieClimateKeeper
from homeassistant.const import STATE_UNKNOWN, Platform, TargetKey
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import entity_registry as er

from .common import (
    ERROR_CONNECTION,
    TEST_RESPONSE,
    TEST_RESPONSE_ERROR,
    assert_entities,
    setup_platform,
)


def cop_entity_id(entity_registry: er.EntityRegistry) -> str:
    """Return the cabin overheat protection climate entity ID."""
    entity_id = entity_registry.async_get_entity_id(
        CLIMATE_DOMAIN,
        "tessie",
        "VINVINVIN-climate_state_cabin_overheat_protection",
    )
    assert entity_id
    return entity_id


@pytest.mark.usefixtures("entity_registry_enabled_by_default")
async def test_climate(
    hass: HomeAssistant, snapshot: SnapshotAssertion, entity_registry: er.EntityRegistry
) -> None:
    """Tests that the climate entity is correct."""

    entry = await setup_platform(hass, [Platform.CLIMATE])

    assert_entities(hass, entry.entry_id, entity_registry, snapshot)

    entity_id = "climate.test_climate"

    # Test setting climate on
    with patch(
        "tesla_fleet_api.tessie.Vehicle.start_climate",
        return_value=TEST_RESPONSE,
    ) as mock_set:
        await hass.services.async_call(
            CLIMATE_DOMAIN,
            ClimateService.SET_HVAC_MODE,
            {
                TargetKey.ENTITY_ID: [entity_id],
                ClimateServiceArgument.HVAC_MODE: HVACMode.HEAT_COOL,
            },
            blocking=True,
        )
        mock_set.assert_awaited_once_with()
    state = hass.states.get(entity_id)
    assert state.state == HVACMode.HEAT_COOL

    # Test setting climate temp
    with (
        patch(
            "tesla_fleet_api.tessie.Vehicle.set_temperatures",
            return_value=TEST_RESPONSE,
        ) as mock_set,
        patch(
            "tesla_fleet_api.tessie.Vehicle.start_climate",
            return_value=TEST_RESPONSE,
        ) as mock_set2,
    ):
        await hass.services.async_call(
            CLIMATE_DOMAIN,
            ClimateService.SET_TEMPERATURE,
            {
                TargetKey.ENTITY_ID: [entity_id],
                ClimateServiceArgument.HVAC_MODE: HVACMode.HEAT_COOL,
                ClimateServiceArgument.TEMPERATURE: 20,
            },
            blocking=True,
        )
        mock_set.assert_awaited_once_with(temperature=20)
        mock_set2.assert_awaited_once_with()
    state = hass.states.get(entity_id)
    assert state.attributes[ClimateEntityStateAttribute.TARGET_TEMPERATURE] == 20

    # Test setting climate preset
    with patch(
        "tesla_fleet_api.tessie.Vehicle.tessie_set_climate_keeper_mode",
        return_value=TEST_RESPONSE,
    ) as mock_set:
        await hass.services.async_call(
            CLIMATE_DOMAIN,
            ClimateService.SET_PRESET_MODE,
            {
                TargetKey.ENTITY_ID: [entity_id],
                ClimateServiceArgument.PRESET_MODE: TessieClimateKeeper.ON,
            },
            blocking=True,
        )
        mock_set.assert_awaited_once_with(mode=1)
    state = hass.states.get(entity_id)
    assert (
        state.attributes[ClimateEntityStateAttribute.PRESET_MODE]
        == TessieClimateKeeper.ON
    )

    # Test setting climate off
    with patch(
        "tesla_fleet_api.tessie.Vehicle.stop_climate",
        return_value=TEST_RESPONSE,
    ) as mock_set:
        await hass.services.async_call(
            CLIMATE_DOMAIN,
            ClimateService.SET_HVAC_MODE,
            {
                TargetKey.ENTITY_ID: [entity_id],
                ClimateServiceArgument.HVAC_MODE: HVACMode.OFF,
            },
            blocking=True,
        )
        mock_set.assert_awaited_once_with()
    state = hass.states.get(entity_id)
    assert state.state == HVACMode.OFF


@pytest.mark.usefixtures("entity_registry_enabled_by_default")
async def test_climate_cop(
    hass: HomeAssistant,
    entity_registry: er.EntityRegistry,
) -> None:
    """Test cabin overheat protection climate mode controls."""

    await setup_platform(hass, [Platform.CLIMATE])
    entity_id = cop_entity_id(entity_registry)

    state = hass.states.get(entity_id)
    assert state
    assert state.state == HVACMode.COOL

    with patch(
        "tesla_fleet_api.tessie.Vehicle.tessie_set_cabin_overheat_protection",
        return_value=TEST_RESPONSE,
    ) as mock_set:
        await hass.services.async_call(
            CLIMATE_DOMAIN,
            ClimateService.SET_HVAC_MODE,
            {
                TargetKey.ENTITY_ID: [entity_id],
                ClimateServiceArgument.HVAC_MODE: HVACMode.OFF,
            },
            blocking=True,
        )
        mock_set.assert_awaited_once_with(on=False)
    state = hass.states.get(entity_id)
    assert state
    assert state.state == HVACMode.OFF

    with patch(
        "tesla_fleet_api.tessie.Vehicle.tessie_set_cabin_overheat_protection",
        return_value=TEST_RESPONSE,
    ) as mock_set:
        await hass.services.async_call(
            CLIMATE_DOMAIN,
            ClimateService.SET_HVAC_MODE,
            {
                TargetKey.ENTITY_ID: [entity_id],
                ClimateServiceArgument.HVAC_MODE: HVACMode.COOL,
            },
            blocking=True,
        )
        mock_set.assert_awaited_once_with(on=True)
    state = hass.states.get(entity_id)
    assert state
    assert state.state == HVACMode.COOL

    with patch(
        "tesla_fleet_api.tessie.Vehicle.tessie_set_cabin_overheat_protection",
        return_value=TEST_RESPONSE,
    ) as mock_set:
        await hass.services.async_call(
            CLIMATE_DOMAIN,
            ClimateService.TURN_ON,
            {TargetKey.ENTITY_ID: [entity_id]},
            blocking=True,
        )
        mock_set.assert_awaited_once_with(on=True)
    state = hass.states.get(entity_id)
    assert state
    assert state.state == HVACMode.COOL

    with patch(
        "tesla_fleet_api.tessie.Vehicle.tessie_set_cabin_overheat_protection",
        return_value=TEST_RESPONSE,
    ) as mock_set:
        await hass.services.async_call(
            CLIMATE_DOMAIN,
            ClimateService.TURN_OFF,
            {TargetKey.ENTITY_ID: [entity_id]},
            blocking=True,
        )
        mock_set.assert_awaited_once_with(on=False)
    state = hass.states.get(entity_id)
    assert state
    assert state.state == HVACMode.OFF


async def test_errors(hass: HomeAssistant) -> None:
    """Tests errors are handled."""

    await setup_platform(hass, [Platform.CLIMATE])
    entity_id = "climate.test_climate"

    invalid_request = InvalidRequest()
    with (
        patch(
            "tesla_fleet_api.tessie.Vehicle.stop_climate",
            side_effect=invalid_request,
        ) as mock_set,
        pytest.raises(HomeAssistantError) as error,
    ):
        await hass.services.async_call(
            CLIMATE_DOMAIN,
            ClimateService.TURN_OFF,
            {TargetKey.ENTITY_ID: [entity_id]},
            blocking=True,
        )
    mock_set.assert_awaited_once_with()
    assert error.value.__cause__ == invalid_request
    assert error.value.translation_domain == "tessie"
    assert error.value.translation_key == "command_failed"

    # Test setting climate on with connection error
    with (
        patch(
            "tesla_fleet_api.tessie.Vehicle.stop_climate",
            side_effect=ERROR_CONNECTION,
        ) as mock_set,
        pytest.raises(HomeAssistantError) as error,
    ):
        await hass.services.async_call(
            CLIMATE_DOMAIN,
            ClimateService.TURN_OFF,
            {TargetKey.ENTITY_ID: [entity_id]},
            blocking=True,
        )
    mock_set.assert_awaited_once_with()
    assert error.value.__cause__ == ERROR_CONNECTION
    assert error.value.translation_domain == "tessie"
    assert error.value.translation_key == "cannot_connect"

    # Test setting climate with child presence detection error
    with (
        patch(
            "tesla_fleet_api.tessie.Vehicle.start_climate",
            return_value={"result": False, "reason": "cpd_enabled"},
        ) as mock_set,
        pytest.raises(HomeAssistantError) as error,
    ):
        await hass.services.async_call(
            CLIMATE_DOMAIN,
            ClimateService.SET_HVAC_MODE,
            {
                TargetKey.ENTITY_ID: [entity_id],
                ClimateServiceArgument.HVAC_MODE: HVACMode.HEAT_COOL,
            },
            blocking=True,
        )
    mock_set.assert_awaited_once_with()
    assert error.value.translation_domain == "tessie"
    assert error.value.translation_key == "cpd_enabled"


@pytest.mark.usefixtures("entity_registry_enabled_by_default")
async def test_climate_cop_errors(
    hass: HomeAssistant,
    entity_registry: er.EntityRegistry,
) -> None:
    """Test cabin overheat protection command errors are handled."""

    await setup_platform(hass, [Platform.CLIMATE])
    entity_id = cop_entity_id(entity_registry)

    with (
        patch(
            "tesla_fleet_api.tessie.Vehicle.tessie_set_cabin_overheat_protection",
            side_effect=ERROR_CONNECTION,
        ) as mock_set,
        pytest.raises(HomeAssistantError) as error,
    ):
        await hass.services.async_call(
            CLIMATE_DOMAIN,
            ClimateService.SET_HVAC_MODE,
            {
                TargetKey.ENTITY_ID: [entity_id],
                ClimateServiceArgument.HVAC_MODE: HVACMode.OFF,
            },
            blocking=True,
        )
    mock_set.assert_awaited_once_with(on=False)
    assert error.value.__cause__ == ERROR_CONNECTION
    assert error.value.translation_key == "cannot_connect"

    with (
        patch(
            "tesla_fleet_api.tessie.Vehicle.tessie_set_cabin_overheat_protection",
            return_value=TEST_RESPONSE_ERROR,
        ) as mock_set,
        pytest.raises(HomeAssistantError) as error,
    ):
        await hass.services.async_call(
            CLIMATE_DOMAIN,
            ClimateService.SET_HVAC_MODE,
            {
                TargetKey.ENTITY_ID: [entity_id],
                ClimateServiceArgument.HVAC_MODE: HVACMode.COOL,
            },
            blocking=True,
        )
    mock_set.assert_awaited_once_with(on=True)
    assert error.value.translation_domain == "tessie"
    assert error.value.translation_key == "command_failed"


@pytest.mark.usefixtures("entity_registry_enabled_by_default")
@pytest.mark.parametrize("power", ["HvacPowerStateOn", "HvacPowerStatePrecondition"])
async def test_streaming_climate(
    hass: HomeAssistant,
    power: str,
    entity_registry: er.EntityRegistry,
    mock_fleet_telemetry_config: AsyncMock,
) -> None:
    """Test climate entities updated via Fleet Telemetry."""
    mock_fleet_telemetry_config.return_value = {
        "synced": True,
        "config": {
            "fields": {
                "HvacPower": {"interval_seconds": 1},
                "HvacLeftTemperatureRequest": {"interval_seconds": 1},
                "InsideTemp": {"interval_seconds": 60},
                "ClimateKeeperMode": {"interval_seconds": 1},
                "CabinOverheatProtectionMode": {"interval_seconds": 1},
            }
        },
    }

    entry = await setup_platform(hass, [Platform.CLIMATE])
    vehicle = entry.runtime_data.vehicles[0]
    assert vehicle.stream_vehicle is not None

    vehicle.stream_vehicle.handle_message(
        {
            "data": [
                {"key": "HvacPower", "value": {"hvacPowerValue": power}},
                {"key": "InsideTemp", "value": {"doubleValue": 21.5000001}},
                {
                    "key": "HvacLeftTemperatureRequest",
                    "value": {"doubleValue": 22.5499999},
                },
                {
                    "key": "ClimateKeeperMode",
                    "value": {"climateKeeperModeValue": "ClimateKeeperModeStateDog"},
                },
                {
                    "key": "CabinOverheatProtectionMode",
                    "value": {
                        "cabinOverheatProtectionModeValue": (
                            "CabinOverheatProtectionModeStateOff"
                        )
                    },
                },
            ]
        }
    )
    await hass.async_block_till_done()

    state = hass.states.get("climate.test_climate")
    assert state is not None
    assert state.state == HVACMode.HEAT_COOL
    assert state.attributes[ClimateEntityStateAttribute.CURRENT_TEMPERATURE] == 21.5
    assert state.attributes[ClimateEntityStateAttribute.TARGET_TEMPERATURE] == 22.5
    assert (
        state.attributes[ClimateEntityStateAttribute.PRESET_MODE]
        == TessieClimateKeeper.DOG
    )

    cop_state = hass.states.get(cop_entity_id(entity_registry))
    assert cop_state is not None
    assert cop_state.state == HVACMode.OFF

    vehicle.stream_vehicle.ingest({"HvacPower": "HvacPowerStateOverheatProtect"})
    assert hass.states.get("climate.test_climate").state == HVACMode.OFF

    vehicle.stream_vehicle.ingest({"HvacPower": "HvacPowerStateUnknown"})
    assert hass.states.get("climate.test_climate").state == STATE_UNKNOWN
