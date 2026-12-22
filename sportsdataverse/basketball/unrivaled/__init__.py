"""Unrivaled (3-on-3 women's basketball) wrappers over the league's own web pages (flat-API family ``unrivaled``).

Runtime only: each function reads one page when you call it. The three game functions read different pages, so one
game costs one request a frame::

    from sportsdataverse.basketball.unrivaled import unrivaled_box_score, unrivaled_schedule

    games = unrivaled_schedule()
    box = unrivaled_box_score(game_id=games["game_id"][0])
"""

from __future__ import annotations

from sportsdataverse.basketball.unrivaled import unrivaled as _api
from sportsdataverse.basketball.unrivaled import unrivaled_parsers as _parsers
from sportsdataverse.basketball.unrivaled.unrivaled import *  # noqa: F401,F403
from sportsdataverse.basketball.unrivaled.unrivaled_parsers import *  # noqa: F401,F403

__all__ = [*_api.__all__, *_parsers.__all__]
