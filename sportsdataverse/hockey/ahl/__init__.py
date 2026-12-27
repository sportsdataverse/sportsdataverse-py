"""sportsdataverse.ahl -- live AHL HockeyTech wrappers (core set + analytics)."""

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

    ahl_season_id: _SeasonReader
    most_recent_ahl_season: _Callable[[], int]
    ahl_schedule: _SeasonTableReader
    ahl_pbp: _GameReader
    ahl_standings: _SeasonTableReader
    ahl_teams: _SeasonTableReader
    ahl_team_roster: _RosterReader
    ahl_player_stats: _PlayerReader
    ahl_leaders: _SeasonTableReader
    ahl_game_summary: _SummaryReader
    ahl_game_shifts: _GameReader
    ahl_player_toi: _GameReader
    ahl_game_corsi: _GameReader
    ahl_shot_value: _ShotReader
    ahl_shooter_games: _ShotReader
    ahl_team_games: _ShotReader
    ahl_goalie_games: _ShotReader
    ahl_arena_adjusted_shots: _ShotReader

    __all__ = [
        "ahl_arena_adjusted_shots",
        "ahl_game_corsi",
        "ahl_game_shifts",
        "ahl_game_summary",
        "ahl_goalie_games",
        "ahl_leaders",
        "ahl_pbp",
        "ahl_player_stats",
        "ahl_player_toi",
        "ahl_schedule",
        "ahl_season_id",
        "ahl_shooter_games",
        "ahl_shot_value",
        "ahl_standings",
        "ahl_team_games",
        "ahl_team_roster",
        "ahl_teams",
        "most_recent_ahl_season",
    ]
else:
    _family = build_family("ahl")
    globals().update(_family)
    __all__ = list(_family)
