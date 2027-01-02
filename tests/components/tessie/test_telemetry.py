"""Test shared Tessie telemetry behavior."""

from unittest.mock import AsyncMock, MagicMock

from homeassistant.components.tessie.telemetry import (
    stream_float,
    stream_int,
    stream_round,
)
from homeassistant.const import Platform
from homeassistant.core import HomeAssistant

from .common import setup_platform


async def test_no_stream_without_consumers(
    hass: HomeAssistant,
    mock_fleet_telemetry_config: AsyncMock,
    mock_tessie_stream_start: MagicMock,
) -> None:
    """A vehicle reporting telemetry does not need a socket without a subscriber."""
    mock_fleet_telemetry_config.return_value = {
        "synced": True,
        "config": {"fields": {"Location": {"interval_seconds": 1}}},
    }
    await setup_platform(hass, [Platform.BUTTON])
    mock_tessie_stream_start.assert_not_called()


def test_stream_numeric_helpers() -> None:
    """Test stream_float and stream_int coercion for telemetry values."""
    assert stream_float(None) is None
    assert stream_float(True) is None
    assert stream_float("not-a-number") is None
    assert stream_float("nan") is None
    assert stream_int("inf") is None
    assert stream_int(10**400) is None
    assert stream_float("54.5") == 54.5
    assert stream_float(42) == 42.0

    assert stream_int(None) is None
    assert stream_int("bad") is None
    assert stream_int("180000") == 180000
    assert stream_int(12.9) == 12

    assert stream_round(None, 1) is None
    assert stream_round("bad", 1) is None
    assert stream_round("nan", 1) is None
    assert stream_round(54.56, 1) == 54.6
    assert stream_round(98.944, 0) == 99
    assert stream_round(71.0, 2) == 71
    assert isinstance(stream_round(71.0, 2), int)
    assert stream_round(360.91, 2) == 360.91
