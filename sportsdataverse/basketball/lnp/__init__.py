"""Italy's Serie A2 men (Lega Nazionale Pallacanestro) wrappers, codegen flat-API family ``lnp``.

The data comes from the league's own site, ``www.legapallacanestro.com``, and the schedule feed its pages load.
Seasons are END years (2026 = 2025-26). A game is keyed by (``season``, ``competition``, ``game_id``), all three as
``lnp_schedule`` returns them. Team and player ids are stable across seasons.

The site asks for ten seconds between requests, and every wrapper keeps to that. A game takes two pages, the box
score and the plays. The box score page feeds ``lnp_game``, ``lnp_periods``, ``lnp_box_players`` and
``lnp_box_teams``, so fetch it once::

    from sportsdataverse.basketball.lnp import lnp_game, parse_lnp_box_players

    raw = lnp_game(season=2026, competition="ita2", game_id="ita2_4", return_parsed=False)
    players = parse_lnp_box_players(raw)

Unofficial use of a public source: payloads are not redistributed as release assets.
"""

from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

# Nested from its first release (generate._NESTED_HOMES): the generated wrappers plus the parsers.
from sportsdataverse.basketball.lnp import lnp as _api
from sportsdataverse.basketball.lnp import lnp_parsers as _parsers
from sportsdataverse.basketball.lnp.lnp import (
    lnp_box_players,
    lnp_box_teams,
    lnp_game,
    lnp_pbp,
    lnp_periods,
    lnp_player,
    lnp_player_seasons,
    lnp_roster,
    lnp_schedule,
    lnp_standings,
)
from sportsdataverse.basketball.lnp.lnp_parsers import (
    parse_lnp_box_players,
    parse_lnp_box_teams,
    parse_lnp_game,
    parse_lnp_pbp,
    parse_lnp_periods,
    parse_lnp_player,
    parse_lnp_player_seasons,
    parse_lnp_roster,
    parse_lnp_schedule,
    parse_lnp_standings,
)

# Static callers need literal exports. At runtime preserve the providers' original order.
if _TYPE_CHECKING:
    __all__ = [
        "lnp_box_players",
        "lnp_box_teams",
        "lnp_game",
        "lnp_pbp",
        "lnp_periods",
        "lnp_player",
        "lnp_player_seasons",
        "lnp_roster",
        "lnp_schedule",
        "lnp_standings",
        "parse_lnp_box_players",
        "parse_lnp_box_teams",
        "parse_lnp_game",
        "parse_lnp_pbp",
        "parse_lnp_periods",
        "parse_lnp_player",
        "parse_lnp_player_seasons",
        "parse_lnp_roster",
        "parse_lnp_schedule",
        "parse_lnp_standings",
    ]
else:
    __all__ = [*_api.__all__, *_parsers.__all__]
