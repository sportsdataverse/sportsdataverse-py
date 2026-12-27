"""sportsdataverse.bchl -- live BCHL HockeyTech wrappers (core set + analytics)."""

from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

from sportsdataverse.hockeytech._family import build_family

if _TYPE_CHECKING:
    from sportsdataverse.hockeytech._family import _SeasonReader, _StandingsReader

    bchl_season_id: _SeasonReader
    bchl_standings: _StandingsReader

    __all__ = ["bchl_season_id", "bchl_standings"]
else:
    _family = build_family("bchl")
    globals().update(_family)
    __all__ = list(_family)
