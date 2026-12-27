"""sportsdataverse.whl -- live WHL HockeyTech wrappers (core set + analytics)."""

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

    whl_season_id: _SeasonReader
    most_recent_whl_season: _Callable[[], int]
    whl_schedule: _SeasonTableReader
    whl_pbp: _GameReader
    whl_standings: _SeasonTableReader
    whl_teams: _SeasonTableReader
    whl_team_roster: _RosterReader
    whl_player_stats: _PlayerReader
    whl_leaders: _SeasonTableReader
    whl_game_summary: _SummaryReader
    whl_game_shifts: _GameReader
    whl_player_toi: _GameReader
    whl_game_corsi: _GameReader

    __all__ = [
        "most_recent_whl_season",
        "whl_game_corsi",
        "whl_game_shifts",
        "whl_game_summary",
        "whl_leaders",
        "whl_pbp",
        "whl_player_stats",
        "whl_player_toi",
        "whl_schedule",
        "whl_season_id",
        "whl_standings",
        "whl_team_roster",
        "whl_teams",
    ]
else:
    _family = build_family("whl")
    globals().update(_family)
    __all__ = list(_family)
