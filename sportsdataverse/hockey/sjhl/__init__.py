"""sportsdataverse.sjhl -- live SJHL HockeyTech wrappers (core set + analytics)."""

from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

from sportsdataverse.hockeytech._family import build_family

if _TYPE_CHECKING:
    from sportsdataverse.hockeytech._family import _SeasonReader, _StandingsReader

    sjhl_season_id: _SeasonReader
    sjhl_standings: _StandingsReader

    __all__ = ["sjhl_season_id", "sjhl_standings"]
else:
    _family = build_family("sjhl")
    globals().update(_family)
    __all__ = list(_family)
