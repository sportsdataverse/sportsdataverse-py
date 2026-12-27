"""sportsdataverse.sjhl -- live SJHL HockeyTech wrappers (core set + analytics)."""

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

    sjhl_season_id: _SeasonReader
    most_recent_sjhl_season: _Callable[[], int]
    sjhl_schedule: _SeasonTableReader
    sjhl_pbp: _GameReader
    sjhl_standings: _SeasonTableReader
    sjhl_teams: _SeasonTableReader
    sjhl_team_roster: _RosterReader
    sjhl_player_stats: _PlayerReader
    sjhl_leaders: _SeasonTableReader
    sjhl_game_summary: _SummaryReader
    sjhl_game_shifts: _GameReader
    sjhl_player_toi: _GameReader
    sjhl_game_corsi: _GameReader

    __all__ = [
        "most_recent_sjhl_season",
        "sjhl_game_corsi",
        "sjhl_game_shifts",
        "sjhl_game_summary",
        "sjhl_leaders",
        "sjhl_pbp",
        "sjhl_player_stats",
        "sjhl_player_toi",
        "sjhl_schedule",
        "sjhl_season_id",
        "sjhl_standings",
        "sjhl_team_roster",
        "sjhl_teams",
    ]
else:
    _family = build_family("sjhl")
    globals().update(_family)
    __all__ = list(_family)
