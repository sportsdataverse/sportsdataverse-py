"""sportsdataverse.ohl -- live OHL HockeyTech wrappers (core set + analytics)."""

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
        _ShotReader,
        _SummaryReader,
    )

    ohl_season_id: _SeasonReader
    most_recent_ohl_season: _Callable[[], int]
    ohl_schedule: _SeasonTableReader
    ohl_pbp: _GameReader
    ohl_standings: _SeasonTableReader
    ohl_teams: _SeasonTableReader
    ohl_team_roster: _RosterReader
    ohl_player_stats: _PlayerReader
    ohl_leaders: _SeasonTableReader
    ohl_game_summary: _SummaryReader
    ohl_game_shifts: _GameReader
    ohl_player_toi: _GameReader
    ohl_game_corsi: _GameReader
    ohl_shot_value: _ShotReader
    ohl_shooter_games: _ShotReader
    ohl_team_games: _ShotReader
    ohl_goalie_games: _ShotReader
    ohl_arena_adjusted_shots: _ShotReader

    __all__ = [
        "ohl_season_id",
        "most_recent_ohl_season",
        "ohl_schedule",
        "ohl_pbp",
        "ohl_standings",
        "ohl_teams",
        "ohl_team_roster",
        "ohl_player_stats",
        "ohl_leaders",
        "ohl_game_summary",
        "ohl_game_shifts",
        "ohl_player_toi",
        "ohl_game_corsi",
        "ohl_shot_value",
        "ohl_shooter_games",
        "ohl_team_games",
        "ohl_goalie_games",
        "ohl_arena_adjusted_shots",
    ]
else:
    _family = build_family("ohl")
    globals().update(_family)
    __all__ = list(_family)
