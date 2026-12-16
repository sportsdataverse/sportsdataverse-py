"""Venues: shared geography helpers and venue weather from free public sources.

See :mod:`sportsdataverse.venues.weather` for the weather fetchers and the issued-before rule
their pregame forecasts follow. The weather names load on first use, so importing
:mod:`sportsdataverse.venues.geo` (as ``nba_rest_travel`` does) stays light.
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from sportsdataverse.venues.weather import (
        weather_forecast_as_issued,
        weather_observed,
        weather_observed_at_venue,
        weather_reanalysis,
        weather_stations_nearest,
    )

__all__ = [
    "weather_forecast_as_issued",
    "weather_observed",
    "weather_observed_at_venue",
    "weather_reanalysis",
    "weather_stations_nearest",
]


def __getattr__(name: str) -> Any:  # PEP 562
    if name in __all__:
        return getattr(importlib.import_module("sportsdataverse.venues.weather"), name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    """This package's names plus the lazy ones, so ``dir()``, tab completion and the docs list them."""
    return sorted({*globals(), *__all__})
