"""sportsdataverse.sphl -- live SPHL HockeyTech wrappers (core set + analytics)."""

from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

from sportsdataverse.hockeytech._family import build_family

if _TYPE_CHECKING:
    from sportsdataverse.hockeytech._family import _SeasonReader, _StandingsReader

    sphl_season_id: _SeasonReader
    sphl_standings: _StandingsReader

    __all__ = ["sphl_season_id", "sphl_standings"]
else:
    _family = build_family("sphl")
    globals().update(_family)
    __all__ = list(_family)
