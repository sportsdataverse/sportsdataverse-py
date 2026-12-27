"""CIBACOPA (Mexico, Pacific coast league) wrappers over cibacopa.mx (codegen flat-API family ``cibacopa``).

The league's site lists the games, teams, standings and players; the box score, plays and shots of a game are on
Genius Sports under the same id::

    from sportsdataverse.basketball.cibacopa import cibacopa_games
    from sportsdataverse.basketball.genius import genius_pbp, genius_player_box

    game_id = cibacopa_games()["game_id"][0]
    players, plays = genius_player_box(match_id=game_id), genius_pbp(match_id=game_id)

Unofficial use of a public source: payloads are not redistributed as release assets.
"""

from __future__ import annotations

# Nested from its first release (generate._NESTED_HOMES): the generated wrappers plus the parsers.
from sportsdataverse.basketball.cibacopa.cibacopa import (
    cibacopa_games,
    cibacopa_players,
    cibacopa_standings,
    cibacopa_teams,
)
from sportsdataverse.basketball.cibacopa.cibacopa_parsers import (
    parse_cibacopa_games,
    parse_cibacopa_players,
    parse_cibacopa_standings,
    parse_cibacopa_teams,
)

# Keep the declared order. Installed wheel checks compare both source lists.
__all__ = [
    "cibacopa_games",
    "cibacopa_teams",
    "cibacopa_standings",
    "cibacopa_players",
    "parse_cibacopa_games",
    "parse_cibacopa_players",
    "parse_cibacopa_standings",
    "parse_cibacopa_teams",
]
