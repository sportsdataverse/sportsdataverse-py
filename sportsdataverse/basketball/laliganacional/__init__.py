"""Argentina's Liga Nacional and Liga Femenina wrappers over laliganacional.com.ar (codegen flat-API family).

``league="laliga"`` is the men's Liga Nacional, ``league="lfb"`` the women's Liga Femenina. The schedule gives each
game's token, which opens the game::

    from sportsdataverse.basketball.laliganacional import laliganacional_pbp, laliganacional_schedule

    games = laliganacional_schedule(league="lfb")
    plays = laliganacional_pbp(league="lfb", game_token=games["game_token"][0])

Unofficial use of a public source: payloads are not redistributed as release assets.
"""

from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

# Nested from its first release (generate._NESTED_HOMES): the generated wrappers plus the parsers.
from sportsdataverse.basketball.laliganacional import laliganacional as _api
from sportsdataverse.basketball.laliganacional import laliganacional_parsers as _parsers
from sportsdataverse.basketball.laliganacional.laliganacional import (
    laliganacional_box_players,
    laliganacional_box_teams,
    laliganacional_game,
    laliganacional_groups,
    laliganacional_pbp,
    laliganacional_periods,
    laliganacional_phases,
    laliganacional_roster,
    laliganacional_schedule,
    laliganacional_shots,
    laliganacional_standings,
)
from sportsdataverse.basketball.laliganacional.laliganacional_parsers import (
    parse_laliganacional_box_players,
    parse_laliganacional_box_teams,
    parse_laliganacional_game,
    parse_laliganacional_groups,
    parse_laliganacional_pbp,
    parse_laliganacional_periods,
    parse_laliganacional_phases,
    parse_laliganacional_roster,
    parse_laliganacional_schedule,
    parse_laliganacional_shots,
    parse_laliganacional_standings,
)

# Static callers need literal exports. At runtime preserve the providers' original order.
if _TYPE_CHECKING:
    __all__ = [
        "laliganacional_box_players",
        "laliganacional_box_teams",
        "laliganacional_game",
        "laliganacional_groups",
        "laliganacional_pbp",
        "laliganacional_periods",
        "laliganacional_phases",
        "laliganacional_roster",
        "laliganacional_schedule",
        "laliganacional_shots",
        "laliganacional_standings",
        "parse_laliganacional_box_players",
        "parse_laliganacional_box_teams",
        "parse_laliganacional_game",
        "parse_laliganacional_groups",
        "parse_laliganacional_pbp",
        "parse_laliganacional_periods",
        "parse_laliganacional_phases",
        "parse_laliganacional_roster",
        "parse_laliganacional_schedule",
        "parse_laliganacional_shots",
        "parse_laliganacional_standings",
    ]
else:
    __all__ = [*_api.__all__, *_parsers.__all__]
