"""BARMER 2. Basketball Bundesliga ProA wrappers, Germany's second division (codegen flat-API family ``proa``).

The data comes from the league's own site (``www.2basketballbundesliga.de``) and its live center
(``live.2basketballbundesliga.de``): keyless, the requests the public pages make for every visitor. Seasons are END
years (2026 = 2025-26), and every season from 2014-15 has its schedule, box scores, plays and shots.

Six wrappers read the same game, and one game costs six requests, so fetch it once and parse it as many ways as
needed::

    from sportsdataverse.basketball.proa import parse_proa_box_players, parse_proa_pbp, proa_game

    raw = proa_game(game_id=2005820, return_parsed=False)
    plays = parse_proa_pbp(raw)
    box = parse_proa_box_players(raw)

Unofficial use of a public source: payloads are not redistributed as release assets.
"""

from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

# Nested from its first release (generate._NESTED_HOMES): the generated wrappers plus the parsers.
from sportsdataverse.basketball.proa import proa as _api
from sportsdataverse.basketball.proa import proa_parsers as _parsers
from sportsdataverse.basketball.proa.proa import (
    proa_box_players,
    proa_box_teams,
    proa_game,
    proa_pbp,
    proa_periods,
    proa_player,
    proa_player_games,
    proa_roster,
    proa_schedule,
    proa_shots,
    proa_standings,
    proa_team_players,
)
from sportsdataverse.basketball.proa.proa_parsers import (
    parse_proa_box_players,
    parse_proa_box_teams,
    parse_proa_game,
    parse_proa_pbp,
    parse_proa_periods,
    parse_proa_player,
    parse_proa_player_games,
    parse_proa_roster,
    parse_proa_schedule,
    parse_proa_shots,
    parse_proa_standings,
    parse_proa_team_players,
)

# Static callers need literal exports. At runtime preserve the providers' original order.
if _TYPE_CHECKING:
    __all__ = [
        "parse_proa_box_players",
        "parse_proa_box_teams",
        "parse_proa_game",
        "parse_proa_pbp",
        "parse_proa_periods",
        "parse_proa_player",
        "parse_proa_player_games",
        "parse_proa_roster",
        "parse_proa_schedule",
        "parse_proa_shots",
        "parse_proa_standings",
        "parse_proa_team_players",
        "proa_box_players",
        "proa_box_teams",
        "proa_game",
        "proa_pbp",
        "proa_periods",
        "proa_player",
        "proa_player_games",
        "proa_roster",
        "proa_schedule",
        "proa_shots",
        "proa_standings",
        "proa_team_players",
    ]
else:
    __all__ = [*_api.__all__, *_parsers.__all__]
