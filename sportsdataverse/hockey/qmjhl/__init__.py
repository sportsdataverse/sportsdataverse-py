"""sportsdataverse.qmjhl -- live QMJHL HockeyTech wrappers (core set + analytics)."""

from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

from sportsdataverse.hockeytech._family import build_family

if _TYPE_CHECKING:
    from sportsdataverse.hockeytech._family import _SeasonReader, _StandingsReader

    qmjhl_season_id: _SeasonReader
    qmjhl_standings: _StandingsReader

    __all__ = ["qmjhl_season_id", "qmjhl_standings"]
else:
    _family = build_family("qmjhl")
    globals().update(_family)
    __all__ = list(_family)
