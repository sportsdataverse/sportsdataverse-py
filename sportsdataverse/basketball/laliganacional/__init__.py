"""Argentina's Liga Nacional and Liga Femenina wrappers over laliganacional.com.ar (codegen flat-API family).

``league="laliga"`` is the men's Liga Nacional, ``league="lfb"`` the women's Liga Femenina. The schedule gives each
game's token, which opens the game::

    from sportsdataverse.basketball.laliganacional import laliganacional_pbp, laliganacional_schedule

    games = laliganacional_schedule(league="lfb")
    plays = laliganacional_pbp(league="lfb", game_token=games["game_token"][0])

Unofficial use of a public source: payloads are not redistributed as release assets.
"""

from __future__ import annotations

# Nested from its first release (generate._NESTED_HOMES): the generated wrappers plus the parsers.
from sportsdataverse.basketball.laliganacional import laliganacional as _api
from sportsdataverse.basketball.laliganacional import laliganacional_parsers as _parsers
from sportsdataverse.basketball.laliganacional.laliganacional import *  # noqa: F401,F403
from sportsdataverse.basketball.laliganacional.laliganacional_parsers import *  # noqa: F401,F403

__all__ = [*_api.__all__, *_parsers.__all__]
