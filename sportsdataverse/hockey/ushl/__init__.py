"""sportsdataverse.ushl -- live USHL HockeyTech wrappers (core set + analytics)."""

from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

from sportsdataverse.hockeytech._family import build_family

if _TYPE_CHECKING:
    from sportsdataverse.hockeytech._family import _SeasonReader, _StandingsReader

    ushl_season_id: _SeasonReader
    ushl_standings: _StandingsReader

    __all__ = ["ushl_season_id", "ushl_standings"]
else:
    _family = build_family("ushl")
    globals().update(_family)
    __all__ = list(_family)
