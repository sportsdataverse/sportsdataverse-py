"""sportsdataverse.vijhl -- live VIJHL HockeyTech wrappers (core set + analytics)."""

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

    vijhl_season_id: _SeasonReader
    most_recent_vijhl_season: _Callable[[], int]
    vijhl_schedule: _SeasonTableReader
    vijhl_pbp: _GameReader
    vijhl_standings: _SeasonTableReader
    vijhl_teams: _SeasonTableReader
    vijhl_team_roster: _RosterReader
    vijhl_player_stats: _PlayerReader
    vijhl_leaders: _SeasonTableReader
    vijhl_game_summary: _SummaryReader
    vijhl_game_shifts: _GameReader
    vijhl_player_toi: _GameReader
    vijhl_game_corsi: _GameReader

    __all__ = [
        "vijhl_season_id",
        "most_recent_vijhl_season",
        "vijhl_schedule",
        "vijhl_pbp",
        "vijhl_standings",
        "vijhl_teams",
        "vijhl_team_roster",
        "vijhl_player_stats",
        "vijhl_leaders",
        "vijhl_game_summary",
        "vijhl_game_shifts",
        "vijhl_player_toi",
        "vijhl_game_corsi",
    ]
else:
    _family = build_family("vijhl")
    globals().update(_family)
    __all__ = list(_family)
