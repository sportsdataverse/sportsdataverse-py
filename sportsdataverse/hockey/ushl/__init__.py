"""sportsdataverse.ushl -- live USHL HockeyTech wrappers (core set + analytics)."""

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

    ushl_season_id: _SeasonReader
    most_recent_ushl_season: _Callable[[], int]
    ushl_schedule: _SeasonTableReader
    ushl_pbp: _GameReader
    ushl_standings: _SeasonTableReader
    ushl_teams: _SeasonTableReader
    ushl_team_roster: _RosterReader
    ushl_player_stats: _PlayerReader
    ushl_leaders: _SeasonTableReader
    ushl_game_summary: _SummaryReader
    ushl_game_shifts: _GameReader
    ushl_player_toi: _GameReader
    ushl_game_corsi: _GameReader

    __all__ = [
        "most_recent_ushl_season",
        "ushl_game_corsi",
        "ushl_game_shifts",
        "ushl_game_summary",
        "ushl_leaders",
        "ushl_pbp",
        "ushl_player_stats",
        "ushl_player_toi",
        "ushl_schedule",
        "ushl_season_id",
        "ushl_standings",
        "ushl_team_roster",
        "ushl_teams",
    ]
else:
    _family = build_family("ushl")
    globals().update(_family)
    __all__ = list(_family)
