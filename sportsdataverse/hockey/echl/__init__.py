"""sportsdataverse.echl -- live ECHL HockeyTech wrappers (core set + analytics)."""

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

    echl_season_id: _SeasonReader
    most_recent_echl_season: _Callable[[], int]
    echl_schedule: _SeasonTableReader
    echl_pbp: _GameReader
    echl_standings: _SeasonTableReader
    echl_teams: _SeasonTableReader
    echl_team_roster: _RosterReader
    echl_player_stats: _PlayerReader
    echl_leaders: _SeasonTableReader
    echl_game_summary: _SummaryReader
    echl_game_shifts: _GameReader
    echl_player_toi: _GameReader
    echl_game_corsi: _GameReader
    echl_shot_value: _ShotReader
    echl_shooter_games: _ShotReader
    echl_team_games: _ShotReader
    echl_goalie_games: _ShotReader
    echl_arena_adjusted_shots: _ShotReader

    __all__ = [
        "echl_season_id",
        "most_recent_echl_season",
        "echl_schedule",
        "echl_pbp",
        "echl_standings",
        "echl_teams",
        "echl_team_roster",
        "echl_player_stats",
        "echl_leaders",
        "echl_game_summary",
        "echl_game_shifts",
        "echl_player_toi",
        "echl_game_corsi",
        "echl_shot_value",
        "echl_shooter_games",
        "echl_team_games",
        "echl_goalie_games",
        "echl_arena_adjusted_shots",
    ]
else:
    _family = build_family("echl")
    globals().update(_family)
    __all__ = list(_family)
