"""sportsdataverse.echl -- live ECHL HockeyTech wrappers (core set + analytics)."""

from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

from sportsdataverse.hockeytech._family import build_family

if _TYPE_CHECKING:
    from sportsdataverse.hockeytech._family import _SeasonReader, _StandingsReader

    echl_season_id: _SeasonReader
    echl_standings: _StandingsReader

    __all__ = ["echl_season_id", "echl_standings"]
else:
    _family = build_family("echl")
    globals().update(_family)
    __all__ = list(_family)
