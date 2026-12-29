"""sportsdataverse.cchl -- live CCHL HockeyTech wrappers (core set + analytics)."""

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

    cchl_season_id: _SeasonReader
    most_recent_cchl_season: _Callable[[], int]
    cchl_schedule: _SeasonTableReader
    cchl_pbp: _GameReader
    cchl_standings: _SeasonTableReader
    cchl_teams: _SeasonTableReader
    cchl_team_roster: _RosterReader
    cchl_player_stats: _PlayerReader
    cchl_leaders: _SeasonTableReader
    cchl_game_summary: _SummaryReader
    cchl_game_shifts: _GameReader
    cchl_player_toi: _GameReader
    cchl_game_corsi: _GameReader

    __all__ = [
        "cchl_game_corsi",
        "cchl_game_shifts",
        "cchl_game_summary",
        "cchl_leaders",
        "cchl_pbp",
        "cchl_player_stats",
        "cchl_player_toi",
        "cchl_schedule",
        "cchl_season_id",
        "cchl_standings",
        "cchl_team_roster",
        "cchl_teams",
        "most_recent_cchl_season",
    ]
else:
    _family = build_family("cchl")
    globals().update(_family)
    __all__ = list(_family)
