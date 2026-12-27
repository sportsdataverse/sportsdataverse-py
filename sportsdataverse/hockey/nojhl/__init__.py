"""sportsdataverse.nojhl -- live NOJHL HockeyTech wrappers (core set + analytics)."""

from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

from sportsdataverse.hockeytech._family import build_family

if _TYPE_CHECKING:
    from collections.abc import Callable as _Callable
    from sportsdataverse.hockeytech._family import (
        _GameReader,
        _PlayerReader,
        _RosterReader,
        _SeasonReader,
        _SeasonTableReader,
        _SummaryReader,
    )

    nojhl_season_id: _SeasonReader
    most_recent_nojhl_season: _Callable[[], int]
    nojhl_schedule: _SeasonTableReader
    nojhl_pbp: _GameReader
    nojhl_standings: _SeasonTableReader
    nojhl_teams: _SeasonTableReader
    nojhl_team_roster: _RosterReader
    nojhl_player_stats: _PlayerReader
    nojhl_leaders: _SeasonTableReader
    nojhl_game_summary: _SummaryReader
    nojhl_game_shifts: _GameReader
    nojhl_player_toi: _GameReader
    nojhl_game_corsi: _GameReader

    __all__ = [
        "nojhl_season_id",
        "most_recent_nojhl_season",
        "nojhl_schedule",
        "nojhl_pbp",
        "nojhl_standings",
        "nojhl_teams",
        "nojhl_team_roster",
        "nojhl_player_stats",
        "nojhl_leaders",
        "nojhl_game_summary",
        "nojhl_game_shifts",
        "nojhl_player_toi",
        "nojhl_game_corsi",
    ]
else:
    _family = build_family("nojhl")
    globals().update(_family)
    __all__ = list(_family)
