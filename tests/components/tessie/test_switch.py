"""Test the Tessie switch platform."""

from unittest.mock import AsyncMock, patch

import pytest
from syrupy.assertion import SnapshotAssertion

from homeassistant.components.switch import DOMAIN as SWITCH_DOMAIN, SwitchService
from homeassistant.components.tessie.switch import DESCRIPTIONS
from homeassistant.const import STATE_OFF, STATE_ON, Platform, TargetKey
from homeassistant.core import HomeAssistant
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.typing import StateType

from .common import RESPONSE_OK, assert_entities, setup_platform


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("Starting", True),
        ("Charging", True),
        ("Stopped", False),
        (True, True),
        (False, False),
        ("Unexpected", False),
        (None, False),
    ],
)
def test_charge_switch_state(value: StateType, expected: bool) -> None:
    """Test charging switch state conversion."""
    description = next(
        description
        for description in DESCRIPTIONS
        if description.key == "charge_state_charging_state"
    )
    assert description.value_func(value) is expected


async def test_switches(
    hass: HomeAssistant, snapshot: SnapshotAssertion, entity_registry: er.EntityRegistry
) -> None:
    """Tests that the switch entities are correct."""

    entry = await setup_platform(hass, [Platform.SWITCH])

    assert_entities(hass, entry.entry_id, entity_registry, snapshot)

    entity_id = "switch.test_charge"
    with patch(
        "homeassistant.components.tessie.switch.start_charging",
    ) as mock_start_charging:
        # Test Switch On
        await hass.services.async_call(
            SWITCH_DOMAIN,
            SwitchService.TURN_ON,
            {TargetKey.ENTITY_ID: [entity_id]},
            blocking=True,
        )
        mock_start_charging.assert_called_once()
    assert hass.states.get(entity_id) == snapshot(name=SwitchService.TURN_ON)

    with patch(
        "homeassistant.components.tessie.switch.stop_charging",
    ) as mock_stop_charging:
        # Test Switch Off
        await hass.services.async_call(
            SWITCH_DOMAIN,
            SwitchService.TURN_OFF,
            {TargetKey.ENTITY_ID: [entity_id]},
            blocking=True,
        )
        mock_stop_charging.assert_called_once()

    assert hass.states.get(entity_id) == snapshot(name=SwitchService.TURN_OFF)


@pytest.mark.usefixtures("entity_registry_enabled_by_default")
@pytest.mark.parametrize(
    ("name", "on", "off"),
    [
        (
            "energy_site_storm_watch",
            "storm_mode",
            "storm_mode",
        ),
        (
            "energy_site_allow_charging_from_grid",
            "grid_import_export",
            "grid_import_export",
        ),
    ],
)
async def test_switch_services(
    hass: HomeAssistant, name: str, on: str, off: str
) -> None:
    """Tests that the switch service calls work."""

    await setup_platform(hass, [Platform.SWITCH])

    entity_id = f"switch.{name}"
    with patch(
        f"tesla_fleet_api.tessie.EnergySite.{on}",
        return_value=RESPONSE_OK,
    ) as call:
        await hass.services.async_call(
            SWITCH_DOMAIN,
            SwitchService.TURN_ON,
            {TargetKey.ENTITY_ID: entity_id},
            blocking=True,
        )
        state = hass.states.get(entity_id)
        assert state.state == STATE_ON
        call.assert_called_once()

    with patch(
        f"tesla_fleet_api.tessie.EnergySite.{off}",
        return_value=RESPONSE_OK,
    ) as call:
        await hass.services.async_call(
            SWITCH_DOMAIN,
            SwitchService.TURN_OFF,
            {TargetKey.ENTITY_ID: entity_id},
            blocking=True,
        )
        state = hass.states.get(entity_id)
        assert state.state == STATE_OFF
        call.assert_called_once()


async def test_streaming_switches(
    hass: HomeAssistant,
    mock_fleet_telemetry_config: AsyncMock,
) -> None:
    """Test vehicle switches updated via Fleet Telemetry."""
    mock_fleet_telemetry_config.return_value = {
        "synced": True,
        "config": {
            "fields": {
                "DefrostMode": {"interval_seconds": 1},
                "SentryMode": {"interval_seconds": 1},
                "ValetModeEnabled": {"interval_seconds": 1},
                "HvacSteeringWheelHeatLevel": {"interval_seconds": 1},
                "DetailedChargeState": {"interval_seconds": 1},
            }
        },
    }

    entry = await setup_platform(hass, [Platform.SWITCH])
    vehicle = entry.runtime_data.vehicles[0]
    assert vehicle.stream_vehicle is not None

    vehicle.stream_vehicle.handle_message(
        {
            "data": [
                {
                    "key": "SentryMode",
                    "value": {"sentryModeStateValue": "SentryModeStateOff"},
                },
                {"key": "ValetModeEnabled", "value": {"booleanValue": True}},
                {
                    "key": "DetailedChargeState",
                    "value": {
                        "detailedChargeStateValue": "DetailedChargeStateCharging"
                    },
                },
            ]
        }
    )
    await hass.async_block_till_done()

    assert hass.states.get("switch.test_sentry_mode").state == STATE_OFF
    assert hass.states.get("switch.test_valet_mode").state == STATE_ON
    assert hass.states.get("switch.test_charge").state == STATE_ON
