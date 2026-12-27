"""sportsdataverse.gojhl -- live GOJHL HockeyTech wrappers (core set + analytics)."""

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

    gojhl_season_id: _SeasonReader
    most_recent_gojhl_season: _Callable[[], int]
    gojhl_schedule: _SeasonTableReader
    gojhl_pbp: _GameReader
    gojhl_standings: _SeasonTableReader
    gojhl_teams: _SeasonTableReader
    gojhl_team_roster: _RosterReader
    gojhl_player_stats: _PlayerReader
    gojhl_leaders: _SeasonTableReader
    gojhl_game_summary: _SummaryReader
    gojhl_game_shifts: _GameReader
    gojhl_player_toi: _GameReader
    gojhl_game_corsi: _GameReader

    __all__ = [
        "gojhl_game_corsi",
        "gojhl_game_shifts",
        "gojhl_game_summary",
        "gojhl_leaders",
        "gojhl_pbp",
        "gojhl_player_stats",
        "gojhl_player_toi",
        "gojhl_schedule",
        "gojhl_season_id",
        "gojhl_standings",
        "gojhl_team_roster",
        "gojhl_teams",
        "most_recent_gojhl_season",
    ]
else:
    _family = build_family("gojhl")
    globals().update(_family)
    __all__ = list(_family)
