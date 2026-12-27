"""sportsdataverse.ohl -- live OHL HockeyTech wrappers (core set + analytics)."""

from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

from sportsdataverse.hockeytech._family import build_family

if _TYPE_CHECKING:
    from sportsdataverse.hockeytech._family import _SeasonReader, _StandingsReader

    ohl_season_id: _SeasonReader
    ohl_standings: _StandingsReader

    __all__ = ["ohl_season_id", "ohl_standings"]
else:
    _family = build_family("ohl")
    globals().update(_family)
    __all__ = list(_family)
