"""sportsdataverse.kijhl -- live KIJHL HockeyTech wrappers (core set + analytics)."""

from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

from sportsdataverse.hockeytech._family import build_family

if _TYPE_CHECKING:
    from sportsdataverse.hockeytech._family import _SeasonReader, _StandingsReader

    kijhl_season_id: _SeasonReader
    kijhl_standings: _StandingsReader

    __all__ = ["kijhl_season_id", "kijhl_standings"]
else:
    _family = build_family("kijhl")
    globals().update(_family)
    __all__ = list(_family)
