"""Hungarian NB I/A wrappers, men and women (codegen flat-API family ``hunbasket``).

The data comes from the Hungarian federation's league site, ``hunbasket.hu``: keyless HTML pages. ``league`` picks the
men's (``"hun"``, the default) or the women's league (``"whun"``); seasons are END years (2026 = 2025-26). A game is
keyed by (``season``, ``game_code``), and the code carries the league and the stage. ``team_id`` and ``player_id`` are
the same in every season; join on them, not on names (club names change with the sponsor).

Schedules, standings and box scores reach back to 2008-09, the play-by-play to 2017-18 and shot positions to 2021-22.
Only finished games are served. ``hunbasket_game``, ``hunbasket_periods``, ``hunbasket_box_players`` and
``hunbasket_box_teams`` read the same page, so fetch it once and parse it as many ways as needed::

    from sportsdataverse.basketball.hunbasket import hunbasket_game, parse_hunbasket_box_players

    raw = hunbasket_game(season=2026, game_code="hun_123069", return_parsed=False)
    box = parse_hunbasket_box_players(raw)

Unofficial use of a public source: payloads are not redistributed as release assets.
"""

from __future__ import annotations

# Nested from its first release (generate._NESTED_HOMES): the generated wrappers plus the parsers.
from sportsdataverse.basketball.hunbasket.hunbasket import (
    hunbasket_box_players,
    hunbasket_box_teams,
    hunbasket_game,
    hunbasket_pbp,
    hunbasket_periods,
    hunbasket_player,
    hunbasket_player_career,
    hunbasket_roster,
    hunbasket_schedule,
    hunbasket_shots,
    hunbasket_stages,
    hunbasket_standings,
)
from sportsdataverse.basketball.hunbasket.hunbasket_parsers import (
    parse_hunbasket_box_players,
    parse_hunbasket_box_teams,
    parse_hunbasket_game,
    parse_hunbasket_pbp,
    parse_hunbasket_periods,
    parse_hunbasket_player,
    parse_hunbasket_player_career,
    parse_hunbasket_roster,
    parse_hunbasket_schedule,
    parse_hunbasket_shots,
    parse_hunbasket_stages,
    parse_hunbasket_standings,
)

# Keep the declared order. Installed wheel checks compare both source lists.
__all__ = [
    "hunbasket_stages",
    "hunbasket_schedule",
    "hunbasket_standings",
    "hunbasket_game",
    "hunbasket_periods",
    "hunbasket_box_players",
    "hunbasket_box_teams",
    "hunbasket_pbp",
    "hunbasket_shots",
    "hunbasket_roster",
    "hunbasket_player",
    "hunbasket_player_career",
    "parse_hunbasket_box_players",
    "parse_hunbasket_box_teams",
    "parse_hunbasket_game",
    "parse_hunbasket_pbp",
    "parse_hunbasket_periods",
    "parse_hunbasket_player",
    "parse_hunbasket_player_career",
    "parse_hunbasket_roster",
    "parse_hunbasket_schedule",
    "parse_hunbasket_shots",
    "parse_hunbasket_stages",
    "parse_hunbasket_standings",
]
