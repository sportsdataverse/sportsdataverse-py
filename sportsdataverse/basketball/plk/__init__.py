"""Polish Basketball League (PLK) wrappers over plk.pl (codegen flat-API family ``plk``).

Seasons are END years (2026 = 2025-26). One game body feeds five frames, so fetch it once and parse it as many ways
as needed::

    from sportsdataverse.basketball.plk import plk_game, parse_plk_box_players, parse_plk_pbp

    raw = plk_game(game_id=200474, return_parsed=False)
    players, plays = parse_plk_box_players(raw), parse_plk_pbp(raw)

Unofficial use of a public source: payloads are not redistributed as release assets.
"""

from __future__ import annotations

# Nested from its first release (generate._NESTED_HOMES): the generated wrappers plus the parsers.
from sportsdataverse.basketball.plk import plk as _api
from sportsdataverse.basketball.plk import plk_parsers as _parsers
from sportsdataverse.basketball.plk.plk import *  # noqa: F401,F403
from sportsdataverse.basketball.plk.plk_parsers import *  # noqa: F401,F403

__all__ = [*_api.__all__, *_parsers.__all__]
