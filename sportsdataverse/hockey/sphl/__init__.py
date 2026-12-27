"""sportsdataverse.sphl -- live SPHL HockeyTech wrappers (core set + analytics)."""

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

    sphl_season_id: _SeasonReader
    most_recent_sphl_season: _Callable[[], int]
    sphl_schedule: _SeasonTableReader
    sphl_pbp: _GameReader
    sphl_standings: _SeasonTableReader
    sphl_teams: _SeasonTableReader
    sphl_team_roster: _RosterReader
    sphl_player_stats: _PlayerReader
    sphl_leaders: _SeasonTableReader
    sphl_game_summary: _SummaryReader
    sphl_game_shifts: _GameReader
    sphl_player_toi: _GameReader
    sphl_game_corsi: _GameReader

    __all__ = [
        "most_recent_sphl_season",
        "sphl_game_corsi",
        "sphl_game_shifts",
        "sphl_game_summary",
        "sphl_leaders",
        "sphl_pbp",
        "sphl_player_stats",
        "sphl_player_toi",
        "sphl_schedule",
        "sphl_season_id",
        "sphl_standings",
        "sphl_team_roster",
        "sphl_teams",
    ]
else:
    _family = build_family("sphl")
    globals().update(_family)
    __all__ = list(_family)
