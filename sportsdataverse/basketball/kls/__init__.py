"""Košarkaška liga Srbije wrappers: Serbia's men's league, over kss-live.com (codegen flat-API family).

The schedule covers a whole season, playoffs included, and gives each game's ``game_id``, which opens the game::

    from sportsdataverse.basketball.kls import kls_pbp, kls_schedule

    games = kls_schedule(season=2026)
    plays = kls_pbp(game_id=games["game_id"][0])

Unofficial use of a public source: payloads are not redistributed as release assets.
"""

from __future__ import annotations

# Nested from its first release (generate._NESTED_HOMES): the generated wrappers plus the parsers.
from sportsdataverse.basketball.kls import kls as _api
from sportsdataverse.basketball.kls import kls_parsers as _parsers
from sportsdataverse.basketball.kls.kls import *  # noqa: F401,F403
from sportsdataverse.basketball.kls.kls_parsers import *  # noqa: F401,F403

__all__ = [*_api.__all__, *_parsers.__all__]
