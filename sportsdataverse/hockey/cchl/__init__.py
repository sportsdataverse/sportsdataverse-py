"""sportsdataverse.cchl -- live CCHL HockeyTech wrappers (core set + analytics)."""

from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

from sportsdataverse.hockeytech._family import build_family

if _TYPE_CHECKING:
    from sportsdataverse.hockeytech._family import _SeasonReader, _StandingsReader

    cchl_season_id: _SeasonReader
    cchl_standings: _StandingsReader

    __all__ = ["cchl_season_id", "cchl_standings"]
else:
    _family = build_family("cchl")
    globals().update(_family)
    __all__ = list(_family)
