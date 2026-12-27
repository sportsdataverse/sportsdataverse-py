"""sportsdataverse.ojhl -- live OJHL HockeyTech wrappers (core set + analytics)."""

from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

from sportsdataverse.hockeytech._family import build_family

if _TYPE_CHECKING:
    from sportsdataverse.hockeytech._family import _SeasonReader, _StandingsReader

    ojhl_season_id: _SeasonReader
    ojhl_standings: _StandingsReader

    __all__ = ["ojhl_season_id", "ojhl_standings"]
else:
    _family = build_family("ojhl")
    globals().update(_family)
    __all__ = list(_family)
