"""sportsdataverse.mjhl -- live MJHL HockeyTech wrappers (core set + analytics)."""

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

    mjhl_season_id: _SeasonReader
    most_recent_mjhl_season: _Callable[[], int]
    mjhl_schedule: _SeasonTableReader
    mjhl_pbp: _GameReader
    mjhl_standings: _SeasonTableReader
    mjhl_teams: _SeasonTableReader
    mjhl_team_roster: _RosterReader
    mjhl_player_stats: _PlayerReader
    mjhl_leaders: _SeasonTableReader
    mjhl_game_summary: _SummaryReader
    mjhl_game_shifts: _GameReader
    mjhl_player_toi: _GameReader
    mjhl_game_corsi: _GameReader

    __all__ = [
        "mjhl_season_id",
        "most_recent_mjhl_season",
        "mjhl_schedule",
        "mjhl_pbp",
        "mjhl_standings",
        "mjhl_teams",
        "mjhl_team_roster",
        "mjhl_player_stats",
        "mjhl_leaders",
        "mjhl_game_summary",
        "mjhl_game_shifts",
        "mjhl_player_toi",
        "mjhl_game_corsi",
    ]
else:
    _family = build_family("mjhl")
    globals().update(_family)
    __all__ = list(_family)
