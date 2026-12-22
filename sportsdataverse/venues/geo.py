"""Shared geography helpers for venue, travel and weather code.

The great-circle distance and the UTC offset lived in :mod:`sportsdataverse.nba.nba_rest_travel`; they
moved here so the venue weather fetchers (:mod:`sportsdataverse.venues.weather`), the game locations
(:mod:`sportsdataverse.venues.locations`) and the NBA rest/travel features share one implementation.
``nba_rest_travel`` imports them, so its fitted constants are unchanged.
"""

from __future__ import annotations

import datetime as dt
from functools import lru_cache
from zoneinfo import ZoneInfo

import polars as pl

#: Mean Earth radius in km (IUGG), the radius ``nba_rest_travel``'s travel features were fit with.
_EARTH_KM = 6371.0


def _haversine_km(lat1: pl.Expr, lon1: pl.Expr, lat2: pl.Expr, lon2: pl.Expr) -> pl.Expr:
    """Great-circle distance in km between two latitude / longitude points (degrees)."""
    p1, p2 = lat1.radians(), lat2.radians()
    a = ((p2 - p1) / 2).sin() ** 2 + p1.cos() * p2.cos() * ((lon2.radians() - lon1.radians()) / 2).sin() ** 2
    return 2 * _EARTH_KM * a.sqrt().arcsin()


@lru_cache(maxsize=4096)
def _utc_offset_hours(tz: str, day: dt.date) -> float:
    """Hours from UTC of ``tz`` at noon on ``day`` (daylight saving included)."""
    off = dt.datetime(day.year, day.month, day.day, 12, tzinfo=ZoneInfo(tz)).utcoffset()
    return 0.0 if off is None else off.total_seconds() / 3600.0
