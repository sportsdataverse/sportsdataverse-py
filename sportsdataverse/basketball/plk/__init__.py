"""Polish Basketball League (PLK) wrappers over plk.pl (codegen flat-API family ``plk``).

Seasons are END years (2026 = 2025-26). One game body feeds five frames, so fetch it once and parse it as many ways
as needed::

    from sportsdataverse.basketball.plk import plk_game, parse_plk_box_players, parse_plk_pbp

    raw = plk_game(game_id=200474, return_parsed=False)
    players, plays = parse_plk_box_players(raw), parse_plk_pbp(raw)

Unofficial use of a public source: payloads are not redistributed as release assets.
"""

from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

# Nested from its first release (generate._NESTED_HOMES): the generated wrappers plus the parsers.
from sportsdataverse.basketball.plk import plk as _api
from sportsdataverse.basketball.plk import plk_parsers as _parsers
from sportsdataverse.basketball.plk.plk import (
    plk_box_players,
    plk_box_teams,
    plk_game,
    plk_games,
    plk_pbp,
    plk_players,
    plk_shots,
    plk_standings,
)
from sportsdataverse.basketball.plk.plk_parsers import (
    parse_plk_box_players,
    parse_plk_box_teams,
    parse_plk_game,
    parse_plk_games,
    parse_plk_pbp,
    parse_plk_players,
    parse_plk_shots,
    parse_plk_standings,
)

# Static callers need literal exports. At runtime preserve the providers' original order.
if _TYPE_CHECKING:
    __all__ = [
        "parse_plk_box_players",
        "parse_plk_box_teams",
        "parse_plk_game",
        "parse_plk_games",
        "parse_plk_pbp",
        "parse_plk_players",
        "parse_plk_shots",
        "parse_plk_standings",
        "plk_box_players",
        "plk_box_teams",
        "plk_game",
        "plk_games",
        "plk_pbp",
        "plk_players",
        "plk_shots",
        "plk_standings",
    ]
else:
    __all__ = [*_api.__all__, *_parsers.__all__]
