"""Venues: where games are played, how far teams travel to them, and the weather there.

:func:`load_espn_venues` loads the venue table, :func:`team_game_locations` places a schedule's games on it, and
:func:`load_game_locations` loads what it returns for every season of eight leagues. See
:mod:`sportsdataverse.venues.weather` for the weather fetchers and the issued-before rule their pregame forecasts
follow. The names load on first use, so importing :mod:`sportsdataverse.venues.geo` (as ``nba_rest_travel`` does)
stays light.
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from sportsdataverse.venues.locations import team_game_locations
    from sportsdataverse.venues.venues_loaders import load_espn_venues, load_game_locations
    from sportsdataverse.venues.weather import (
        weather_forecast_as_issued,
        weather_observed,
        weather_observed_at_venue,
        weather_reanalysis,
        weather_stations_nearest,
    )

__all__ = [
    "load_espn_venues",
    "load_game_locations",
    "team_game_locations",
    "weather_forecast_as_issued",
    "weather_observed",
    "weather_observed_at_venue",
    "weather_reanalysis",
    "weather_stations_nearest",
]


def __getattr__(name: str) -> Any:  # PEP 562
    if name in __all__:
        modules = {
            "load_game_locations": "venues_loaders",
            "team_game_locations": "locations",
            "load_espn_venues": "venues_loaders",
        }
        module = modules.get(name, "weather")
        return getattr(importlib.import_module(f"sportsdataverse.venues.{module}"), name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    """This package's names plus the lazy ones, so ``dir()``, tab completion and the docs list them."""
    return sorted({*globals(), *__all__})
