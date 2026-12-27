"""sportsdataverse.mhl -- live MHL HockeyTech wrappers (core set + analytics)."""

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

    mhl_season_id: _SeasonReader
    most_recent_mhl_season: _Callable[[], int]
    mhl_schedule: _SeasonTableReader
    mhl_pbp: _GameReader
    mhl_standings: _SeasonTableReader
    mhl_teams: _SeasonTableReader
    mhl_team_roster: _RosterReader
    mhl_player_stats: _PlayerReader
    mhl_leaders: _SeasonTableReader
    mhl_game_summary: _SummaryReader
    mhl_game_shifts: _GameReader
    mhl_player_toi: _GameReader
    mhl_game_corsi: _GameReader

    __all__ = [
        "mhl_season_id",
        "most_recent_mhl_season",
        "mhl_schedule",
        "mhl_pbp",
        "mhl_standings",
        "mhl_teams",
        "mhl_team_roster",
        "mhl_player_stats",
        "mhl_leaders",
        "mhl_game_summary",
        "mhl_game_shifts",
        "mhl_player_toi",
        "mhl_game_corsi",
    ]
else:
    _family = build_family("mhl")
    globals().update(_family)
    __all__ = list(_family)
