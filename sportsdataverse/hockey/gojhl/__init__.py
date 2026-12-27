"""sportsdataverse.gojhl -- live GOJHL HockeyTech wrappers (core set + analytics)."""

from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

from sportsdataverse.hockeytech._family import build_family

if _TYPE_CHECKING:
    from sportsdataverse.hockeytech._family import _SeasonReader, _StandingsReader

    gojhl_season_id: _SeasonReader
    gojhl_standings: _StandingsReader

    __all__ = ["gojhl_season_id", "gojhl_standings"]
else:
    _family = build_family("gojhl")
    globals().update(_family)
    __all__ = list(_family)
