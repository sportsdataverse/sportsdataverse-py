"""sportsdataverse.qmjhl -- live QMJHL HockeyTech wrappers (core set + analytics)."""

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

    qmjhl_season_id: _SeasonReader
    most_recent_qmjhl_season: _Callable[[], int]
    qmjhl_schedule: _SeasonTableReader
    qmjhl_pbp: _GameReader
    qmjhl_standings: _SeasonTableReader
    qmjhl_teams: _SeasonTableReader
    qmjhl_team_roster: _RosterReader
    qmjhl_player_stats: _PlayerReader
    qmjhl_leaders: _SeasonTableReader
    qmjhl_game_summary: _SummaryReader
    qmjhl_game_shifts: _GameReader
    qmjhl_player_toi: _GameReader
    qmjhl_game_corsi: _GameReader
    qmjhl_shot_value: _ShotReader
    qmjhl_shooter_games: _ShotReader
    qmjhl_team_games: _ShotReader
    qmjhl_goalie_games: _ShotReader
    qmjhl_arena_adjusted_shots: _ShotReader

    __all__ = [
        "qmjhl_season_id",
        "most_recent_qmjhl_season",
        "qmjhl_schedule",
        "qmjhl_pbp",
        "qmjhl_standings",
        "qmjhl_teams",
        "qmjhl_team_roster",
        "qmjhl_player_stats",
        "qmjhl_leaders",
        "qmjhl_game_summary",
        "qmjhl_game_shifts",
        "qmjhl_player_toi",
        "qmjhl_game_corsi",
        "qmjhl_shot_value",
        "qmjhl_shooter_games",
        "qmjhl_team_games",
        "qmjhl_goalie_games",
        "qmjhl_arena_adjusted_shots",
    ]
else:
    _family = build_family("qmjhl")
    globals().update(_family)
    __all__ = list(_family)
