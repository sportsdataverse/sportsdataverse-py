"""WNBA share of defensive possessions a player ends -- a thin shim over the NBA core (league_id='10').

:mod:`sportsdataverse.nba.nba_player_possessions_ended` is league-agnostic: ``league_id="10"`` reads the
``wnba_stats_*`` releases and a gate of 500 defensive possessions. Charges drawn are not
published for the WNBA, so the share is steals plus recovered blocks.
"""

from __future__ import annotations

import functools

from sportsdataverse.nba.nba_player_possessions_ended import nba_player_possessions_ended
from sportsdataverse.wnba._bind import wnba_doc, wnba_signature

wnba_player_possessions_ended = functools.partial(nba_player_possessions_ended, league_id="10")
functools.update_wrapper(wnba_player_possessions_ended, nba_player_possessions_ended)
wnba_player_possessions_ended.__signature__ = wnba_signature(nba_player_possessions_ended)  # type: ignore[attr-defined]
wnba_player_possessions_ended.__doc__ = wnba_doc(
    "WNBA share of defensive possessions a player ends (league_id='10'). See sportsdataverse.nba.nba_player_possessions_ended.nba_player_possessions_ended.",
    nba_player_possessions_ended,
)

__all__ = ["wnba_player_possessions_ended"]
