"""sportsdataverse.nojhl -- live NOJHL HockeyTech wrappers (core set + analytics)."""

from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

from sportsdataverse.hockeytech._family import build_family

if _TYPE_CHECKING:
    from sportsdataverse.hockeytech._family import _SeasonReader, _StandingsReader

    nojhl_season_id: _SeasonReader
    nojhl_standings: _StandingsReader

    __all__ = ["nojhl_season_id", "nojhl_standings"]
else:
    _family = build_family("nojhl")
    globals().update(_family)
    __all__ = list(_family)
