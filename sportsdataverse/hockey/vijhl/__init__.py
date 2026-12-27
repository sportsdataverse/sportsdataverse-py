"""sportsdataverse.vijhl -- live VIJHL HockeyTech wrappers (core set + analytics)."""

from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

from sportsdataverse.hockeytech._family import build_family

if _TYPE_CHECKING:
    from sportsdataverse.hockeytech._family import _SeasonReader, _StandingsReader

    vijhl_season_id: _SeasonReader
    vijhl_standings: _StandingsReader

    __all__ = ["vijhl_season_id", "vijhl_standings"]
else:
    _family = build_family("vijhl")
    globals().update(_family)
    __all__ = list(_family)
