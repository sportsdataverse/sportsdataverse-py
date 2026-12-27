"""sportsdataverse.ojhl -- live OJHL HockeyTech wrappers (core set + analytics)."""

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

    ojhl_season_id: _SeasonReader
    most_recent_ojhl_season: _Callable[[], int]
    ojhl_schedule: _SeasonTableReader
    ojhl_pbp: _GameReader
    ojhl_standings: _SeasonTableReader
    ojhl_teams: _SeasonTableReader
    ojhl_team_roster: _RosterReader
    ojhl_player_stats: _PlayerReader
    ojhl_leaders: _SeasonTableReader
    ojhl_game_summary: _SummaryReader
    ojhl_game_shifts: _GameReader
    ojhl_player_toi: _GameReader
    ojhl_game_corsi: _GameReader

    __all__ = [
        "most_recent_ojhl_season",
        "ojhl_game_corsi",
        "ojhl_game_shifts",
        "ojhl_game_summary",
        "ojhl_leaders",
        "ojhl_pbp",
        "ojhl_player_stats",
        "ojhl_player_toi",
        "ojhl_schedule",
        "ojhl_season_id",
        "ojhl_standings",
        "ojhl_team_roster",
        "ojhl_teams",
    ]
else:
    _family = build_family("ojhl")
    globals().update(_family)
    __all__ = list(_family)
