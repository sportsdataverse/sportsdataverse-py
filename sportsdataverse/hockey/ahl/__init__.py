"""sportsdataverse.ahl -- live AHL HockeyTech wrappers (core set + analytics)."""

from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

from sportsdataverse.hockeytech._family import build_family

if _TYPE_CHECKING:
    from sportsdataverse.hockeytech._family import _SeasonReader, _StandingsReader

    ahl_season_id: _SeasonReader
    ahl_standings: _StandingsReader

    __all__ = ["ahl_season_id", "ahl_standings"]
else:
    _family = build_family("ahl")
    globals().update(_family)
    __all__ = list(_family)
