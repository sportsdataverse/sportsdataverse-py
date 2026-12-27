"""sportsdataverse.kijhl -- live KIJHL HockeyTech wrappers (core set + analytics)."""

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

    kijhl_season_id: _SeasonReader
    most_recent_kijhl_season: _Callable[[], int]
    kijhl_schedule: _SeasonTableReader
    kijhl_pbp: _GameReader
    kijhl_standings: _SeasonTableReader
    kijhl_teams: _SeasonTableReader
    kijhl_team_roster: _RosterReader
    kijhl_player_stats: _PlayerReader
    kijhl_leaders: _SeasonTableReader
    kijhl_game_summary: _SummaryReader
    kijhl_game_shifts: _GameReader
    kijhl_player_toi: _GameReader
    kijhl_game_corsi: _GameReader

    __all__ = [
        "kijhl_season_id",
        "most_recent_kijhl_season",
        "kijhl_schedule",
        "kijhl_pbp",
        "kijhl_standings",
        "kijhl_teams",
        "kijhl_team_roster",
        "kijhl_player_stats",
        "kijhl_leaders",
        "kijhl_game_summary",
        "kijhl_game_shifts",
        "kijhl_player_toi",
        "kijhl_game_corsi",
    ]
else:
    _family = build_family("kijhl")
    globals().update(_family)
    __all__ = list(_family)
