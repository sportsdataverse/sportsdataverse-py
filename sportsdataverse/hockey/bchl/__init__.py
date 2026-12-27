"""sportsdataverse.bchl -- live BCHL HockeyTech wrappers (core set + analytics)."""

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

    bchl_season_id: _SeasonReader
    most_recent_bchl_season: _Callable[[], int]
    bchl_schedule: _SeasonTableReader
    bchl_pbp: _GameReader
    bchl_standings: _SeasonTableReader
    bchl_teams: _SeasonTableReader
    bchl_team_roster: _RosterReader
    bchl_player_stats: _PlayerReader
    bchl_leaders: _SeasonTableReader
    bchl_game_summary: _SummaryReader
    bchl_game_shifts: _GameReader
    bchl_player_toi: _GameReader
    bchl_game_corsi: _GameReader

    __all__ = [
        "bchl_season_id",
        "most_recent_bchl_season",
        "bchl_schedule",
        "bchl_pbp",
        "bchl_standings",
        "bchl_teams",
        "bchl_team_roster",
        "bchl_player_stats",
        "bchl_leaders",
        "bchl_game_summary",
        "bchl_game_shifts",
        "bchl_player_toi",
        "bchl_game_corsi",
    ]
else:
    _family = build_family("bchl")
    globals().update(_family)
    __all__ = list(_family)
