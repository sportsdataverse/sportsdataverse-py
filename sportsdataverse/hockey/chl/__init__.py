"""sportsdataverse.chl -- live CHL HockeyTech wrappers (core set + analytics)."""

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

    chl_season_id: _SeasonReader
    most_recent_chl_season: _Callable[[], int]
    chl_schedule: _SeasonTableReader
    chl_pbp: _GameReader
    chl_standings: _SeasonTableReader
    chl_teams: _SeasonTableReader
    chl_team_roster: _RosterReader
    chl_player_stats: _PlayerReader
    chl_leaders: _SeasonTableReader
    chl_game_summary: _SummaryReader
    chl_game_shifts: _GameReader
    chl_player_toi: _GameReader
    chl_game_corsi: _GameReader

    __all__ = [
        "chl_game_corsi",
        "chl_game_shifts",
        "chl_game_summary",
        "chl_leaders",
        "chl_pbp",
        "chl_player_stats",
        "chl_player_toi",
        "chl_schedule",
        "chl_season_id",
        "chl_standings",
        "chl_team_roster",
        "chl_teams",
        "most_recent_chl_season",
    ]
else:
    _family = build_family("chl")
    globals().update(_family)
    __all__ = list(_family)
