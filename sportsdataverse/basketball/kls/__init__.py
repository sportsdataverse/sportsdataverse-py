"""Košarkaška liga Srbije wrappers: Serbia's men's league, over kss-live.com (codegen flat-API family).

The schedule covers a whole season, playoffs included, and gives each game's ``game_id``, which opens the game::

    from sportsdataverse.basketball.kls import kls_pbp, kls_schedule

    games = kls_schedule(season=2026)
    plays = kls_pbp(game_id=games["game_id"][0])

Unofficial use of a public source: payloads are not redistributed as release assets.
"""

from __future__ import annotations

# Nested from its first release (generate._NESTED_HOMES): the generated wrappers plus the parsers.
from sportsdataverse.basketball.kls.kls import (
    kls_box_players,
    kls_box_teams,
    kls_game,
    kls_pbp,
    kls_periods,
    kls_player_games,
    kls_player_season_stats,
    kls_schedule,
    kls_standings,
    kls_team_games,
)
from sportsdataverse.basketball.kls.kls_parsers import (
    parse_kls_box_players,
    parse_kls_box_teams,
    parse_kls_game,
    parse_kls_pbp,
    parse_kls_periods,
    parse_kls_player_games,
    parse_kls_player_season_stats,
    parse_kls_schedule,
    parse_kls_standings,
    parse_kls_team_games,
)

# Keep the declared order. Installed wheel checks compare both source lists.
__all__ = [
    "kls_schedule",
    "kls_game",
    "kls_periods",
    "kls_box_players",
    "kls_box_teams",
    "kls_pbp",
    "kls_standings",
    "kls_team_games",
    "kls_player_season_stats",
    "kls_player_games",
    "parse_kls_box_players",
    "parse_kls_box_teams",
    "parse_kls_game",
    "parse_kls_pbp",
    "parse_kls_periods",
    "parse_kls_player_games",
    "parse_kls_player_season_stats",
    "parse_kls_schedule",
    "parse_kls_standings",
    "parse_kls_team_games",
]
