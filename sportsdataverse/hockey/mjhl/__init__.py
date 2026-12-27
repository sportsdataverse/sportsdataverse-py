"""sportsdataverse.mjhl -- live MJHL HockeyTech wrappers (core set + analytics)."""

from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

from sportsdataverse.hockeytech._family import build_family

if _TYPE_CHECKING:
    from sportsdataverse.hockeytech._family import _SeasonReader, _StandingsReader

    mjhl_season_id: _SeasonReader
    mjhl_standings: _StandingsReader

    __all__ = ["mjhl_season_id", "mjhl_standings"]
else:
    _family = build_family("mjhl")
    globals().update(_family)
    __all__ = list(_family)
