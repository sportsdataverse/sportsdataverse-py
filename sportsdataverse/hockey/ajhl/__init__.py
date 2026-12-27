"""sportsdataverse.ajhl -- live AJHL HockeyTech wrappers (core set + analytics)."""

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

    ajhl_season_id: _SeasonReader
    most_recent_ajhl_season: _Callable[[], int]
    ajhl_schedule: _SeasonTableReader
    ajhl_pbp: _GameReader
    ajhl_standings: _SeasonTableReader
    ajhl_teams: _SeasonTableReader
    ajhl_team_roster: _RosterReader
    ajhl_player_stats: _PlayerReader
    ajhl_leaders: _SeasonTableReader
    ajhl_game_summary: _SummaryReader
    ajhl_game_shifts: _GameReader
    ajhl_player_toi: _GameReader
    ajhl_game_corsi: _GameReader

    __all__ = [
        "ajhl_game_corsi",
        "ajhl_game_shifts",
        "ajhl_game_summary",
        "ajhl_leaders",
        "ajhl_pbp",
        "ajhl_player_stats",
        "ajhl_player_toi",
        "ajhl_schedule",
        "ajhl_season_id",
        "ajhl_standings",
        "ajhl_team_roster",
        "ajhl_teams",
        "most_recent_ajhl_season",
    ]
else:
    _family = build_family("ajhl")
    globals().update(_family)
    __all__ = list(_family)
