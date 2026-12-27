"""sportsdataverse.whl -- live WHL HockeyTech wrappers (core set + analytics)."""

from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

from sportsdataverse.hockeytech._family import build_family

if _TYPE_CHECKING:
    from sportsdataverse.hockeytech._family import _SeasonReader, _StandingsReader

    whl_season_id: _SeasonReader
    whl_standings: _StandingsReader

    __all__ = ["whl_season_id", "whl_standings"]
else:
    _family = build_family("whl")
    globals().update(_family)
    __all__ = list(_family)
