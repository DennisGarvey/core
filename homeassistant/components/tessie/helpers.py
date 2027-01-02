"""Tessie helper functions."""

from collections.abc import Awaitable
from typing import Any

from aiohttp import ClientError
from tesla_fleet_api.exceptions import TeslaFleetError

from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.typing import StateType

from . import _LOGGER
from .const import DOMAIN, TRANSLATED_ERRORS, TessieChargeStates


def charge_state_to_option(value: StateType) -> str | None:
    """Convert Tessie charging state values into enum sensor options."""
    if isinstance(value, str):
        return TessieChargeStates.get(
            value, value if value in TessieChargeStates.values() else None
        )
    if isinstance(value, bool):
        return (
            TessieChargeStates["Charging"] if value else TessieChargeStates["Stopped"]
        )
    return None


async def handle_command(command: Awaitable[dict[str, Any]]) -> dict[str, Any]:
    """Handle an awaitable Vehicle/EnergySite command."""
    try:
        result = await command
    except ClientError as e:
        raise HomeAssistantError(
            translation_domain=DOMAIN,
            translation_key="cannot_connect",
        ) from e
    except TeslaFleetError as e:
        raise HomeAssistantError(
            translation_domain=DOMAIN,
            translation_key="command_failed",
            translation_placeholders={"message": e.message},
        ) from e
    _LOGGER.debug("Command result: %s", result)
    return result


async def handle_vehicle_command(command: Awaitable[dict[str, Any]], name: str) -> None:
    """Check both Tessie and Fleet command results for explicit rejection."""
    response = await handle_command(command)
    if "response" in response:
        response = response["response"]
    if isinstance(response, dict) and response.get("result") is False:
        reason: str = response.get("reason", "unknown")
        translation_key = TRANSLATED_ERRORS.get(reason, "command_failed")
        raise HomeAssistantError(
            translation_domain=DOMAIN,
            translation_key=translation_key,
            translation_placeholders={"name": name, "message": reason},
        )


def stream_hvac_power(value: str) -> bool | None:
    """Return whether primary climate control is active."""
    if value in ("HvacPowerStateOn", "HvacPowerStatePrecondition"):
        return True
    if value in ("HvacPowerStateOff", "HvacPowerStateOverheatProtect"):
        return False
    return None


def stream_bool(value: Any) -> bool | None:
    """Accept boolean telemetry values, including false."""
    return value if isinstance(value, bool) else None


def stream_window(value: Any) -> bool | None:
    """Convert a window state to the open flag used by /state."""
    if value in ("WindowStateOpened", "WindowStatePartiallyOpen"):
        return True
    return False if value == "WindowStateClosed" else None


def stream_charge_state(value: Any) -> str | None:
    """Map a DetailedChargeState enum to the cached charging state."""
    if isinstance(value, str):
        state = value.removeprefix("DetailedChargeState")
        if state in TessieChargeStates:
            return state
    return None


def stream_charger_type(value: Any) -> str | None:
    """Normalize charging cable types to the cached vehicle format."""
    if not isinstance(value, str):
        return None
    kind = value.removeprefix("CableType")
    return "<invalid>" if kind in ("Invalid", "Unknown", "SNA") else kind
