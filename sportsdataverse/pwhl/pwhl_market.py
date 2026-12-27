"""PWHL game market -- thin shim over :mod:`sportsdataverse.nhl.nhl_market`.

Re-exports the NHL pregame + in-game win-probability surface with
``league="pwhl"`` defaulted (the closed-form trio + the logistic scorer are
league-agnostic; PWHL constants come from ``LEAGUE_CONSTANTS["pwhl"]``).
Same by-reference pattern as ``wbb_rapm`` over ``mbb_rapm``.

The live model is the NHL one: 187 PWHL games were too few to improve on its coefficients
(``tools/models/pwhl_prediction/train_pwhl_in_game_wp.py``). The PWHL has its own file so that a later refit
changes nothing else.

Example:
    Quick start::

        from sportsdataverse.pwhl.pwhl_market import pwhl_predict_games

        preds = pwhl_predict_games(games, ratings)

See Also:
    * `nhl-api-py`_ -- companion NHL Python client (the core this shim re-exports).

.. _nhl-api-py: https://github.com/coreyjs/nhl-api-py
"""

from __future__ import annotations

import importlib
from typing import Any

import polars as pl

from sportsdataverse.pwhl._impact_contract import is_hockeytech_pbp, pwhl_game_state
from sportsdataverse.pwhl.pwhl_xg_proxy import _one_spelling

# ponytail: importlib.import_module for uniformity with the other two shims
# (nhl_market itself isn't name-shadowed, but this keeps the pattern identical
# and monkeypatch-interceptable).
_core = importlib.import_module("sportsdataverse.nhl.nhl_market")

__all__ = ["pwhl_predict_games", "pwhl_in_game_win_prob"]


def pwhl_predict_games(games: Any, ratings: Any, *, league: str = "pwhl", **kwargs: Any) -> Any:
    """PWHL vectorized pregame margin/win-prob/total (+ market edge).

    Delegates to :func:`sportsdataverse.nhl.nhl_market.nhl_predict_games` with
    ``league="pwhl"`` defaulted.

    Note:
        The shipped ``LEAGUE_CONSTANTS["pwhl"].margin_sd`` (1.19) is the
        coords-paired 2025 fit (T5.3b); this method-blind runtime path uses
        it for quality-method ratings too (a ~1e-3 win-probability effect).
        To reproduce the documented 1.21 quality-paired backtest exactly,
        swap the constants row via ``dataclasses.replace``::

            import dataclasses
            from sportsdataverse.nhl import nhl_prediction_constants as npc
            npc.LEAGUE_CONSTANTS["pwhl"] = dataclasses.replace(
                npc.get_constants("pwhl"), margin_sd=1.21)

    Args:
        games: a schedule-shaped frame (``game_id``, ``home_team``, ``away_team``, ``neutral_site``).
        ratings: a :func:`pwhl_team_ratings`-shaped frame.
        league: league key (defaults to ``"pwhl"``).
        **kwargs: forwarded to the NHL core (``odds``, ``return_as_pandas``).

    Returns:
        The NHL core's per-game prediction frame, computed with PWHL constants. A game whose schedule
        spells ``"Montreal"`` finds the ratings of ``"Montréal"`` and comes back with that name.

    Example:
        Quick start::

            from sportsdataverse.pwhl.pwhl_market import pwhl_predict_games
            preds = pwhl_predict_games(games, ratings)
    """
    games = _one_spelling(games, "home_team", "away_team")
    return _core.nhl_predict_games(games, _one_spelling(ratings, "team"), league=league, **kwargs)


def pwhl_in_game_win_prob(pbp: Any, pregame_home_prob: float, *, league: str = "pwhl", **kwargs: Any) -> Any:
    """PWHL per-play live home win probability from the bundled in-game model.

    Takes the plays of ``pwhl_pbp`` or ``load_pwhl_pbp`` as they are: the score is counted from the shots,
    and the skaters and goalies on the ice are replayed from the penalties and goalie changes. Every row then scores
    through :func:`sportsdataverse.nhl.nhl_market.nhl_in_game_win_prob` with ``league="pwhl"`` defaulted. Shootout
    rows score as tied overtime, so the last row of a shootout game is not 1 or 0.

    The coefficients are the NHL model's, unchanged. On the 162 PWHL games from 2025-26 to December 23, 2026, which
    chose nothing, they scored a log loss of 0.514 (0.674 for the pregame number alone, 0.515 for a PWHL fit of the
    score and time alone, a tie), with a calibration slope of 1.00 (95% interval 0.74 to 1.34).

    Args:
        pbp: a polars frame of one game's plays from ``pwhl_pbp`` or ``load_pwhl_pbp``, or one shaped like
            ``load_nhl_pbp_full``.
        pregame_home_prob: the pregame home win probability anchor, such as :func:`pwhl_predict_games` gives.
        league: league key (defaults to ``"pwhl"``).
        **kwargs: forwarded to the NHL core (``return_as_pandas``).

    Returns:
        The NHL core's per-play ``home_win_prob`` frame, one row per row of ``pbp``.

    Raises:
        ValueError: a column that the replay needs is missing.

    Example:
        Quick start::

            from sportsdataverse.pwhl import pwhl_in_game_win_prob, pwhl_pbp

            wp = pwhl_in_game_win_prob(pwhl_pbp(210), pregame_home_prob=0.55)
            print(wp.tail())
    """
    if isinstance(pbp, pl.DataFrame) and is_hockeytech_pbp(pbp) and pbp.height > 0:
        pbp = pwhl_game_state(pbp)
    return _core.nhl_in_game_win_prob(pbp, pregame_home_prob, league=league, **kwargs)
