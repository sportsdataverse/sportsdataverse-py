"""WNBA playoff series (BB-D43) -- thin shims over the NBA core (league_id='10').

:mod:`sportsdataverse.nba.nba_playoff_series` is league-agnostic: ``league_id="10"`` reads the
``wnba`` ESPN schedule and box score releases and the WNBA Finals clinch rule.
"""

from __future__ import annotations

from sportsdataverse.nba.nba_playoff_series import (
    nba_playoff_series as _series,
    nba_playoff_series_players as _players,
    nba_playoff_series_teams as _teams,
)
from sportsdataverse.wnba._bind import _bind

wnba_playoff_series = _bind(_series, "WNBA postseason games keyed to their series")
wnba_playoff_series_teams = _bind(_teams, "WNBA team totals per playoff series")
wnba_playoff_series_players = _bind(_players, "WNBA player totals per playoff series against the regular season")

__all__ = ["wnba_playoff_series", "wnba_playoff_series_players", "wnba_playoff_series_teams"]
