"""sportsdataverse.chl -- live CHL HockeyTech wrappers (core set + analytics)."""

from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

from sportsdataverse.hockeytech._family import build_family

if _TYPE_CHECKING:
    from sportsdataverse.hockeytech._family import _SeasonReader, _StandingsReader

    chl_season_id: _SeasonReader
    chl_standings: _StandingsReader

    __all__ = ["chl_season_id", "chl_standings"]
else:
    _family = build_family("chl")
    globals().update(_family)
    __all__ = list(_family)
