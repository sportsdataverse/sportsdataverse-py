"""Live lineups for women's college basketball: the :mod:`sportsdataverse.mbb.mbb_live_stints` walk over four quarters."""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal, overload

import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse._common.live_stints import live_stints

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["wbb_live_stints"]


@overload
def wbb_live_stints(
    plays: pl.DataFrame, player_box: pl.DataFrame, *, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...
@overload
def wbb_live_stints(
    plays: pl.DataFrame, player_box: pl.DataFrame, *, return_as_pandas: Literal[True]
) -> pd.DataFrame: ...
def wbb_live_stints(
    plays: pl.DataFrame, player_box: pl.DataFrame, *, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Every player's stretches on the floor so far in a women's college game, from ESPN's plays.

    The women's twin of :func:`~sportsdataverse.mbb.mbb_live_stints.mbb_live_stints`, which has the rules. Over 600 games
    of 2025-26 it left out 0.8% of the clock, and a player's minutes were within one of the box's 98% of the time.

    Args:
        plays: The game's plays (:func:`~sportsdataverse.wbb.wbb_play_by_play.helper_wbb_play_by_play`), or
            :func:`~sportsdataverse.wbb.wbb_loaders.load_wbb_pbp` rows of any number of games.
        player_box: The same games' player box, for the starters:
            :func:`~sportsdataverse.wbb.wbb_player_box.helper_wbb_player_box` with ``allow_partial=True`` during a game,
            or :func:`~sportsdataverse.wbb.wbb_loaders.load_wbb_player_boxscore`.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per player and stint, with the columns of :func:`~sportsdataverse.mbb.mbb_live_stints.mbb_live_stints`.

    Raises:
        polars.exceptions.ColumnNotFoundError: If either frame lacks a column the walk reads.

    Example:
        Who is on the floor in a live game::

            import polars as pl
            from sportsdataverse.wbb import (
                espn_wbb_pbp, helper_wbb_play_by_play, helper_wbb_player_box, wbb_live_stints,
            )
            game = espn_wbb_pbp(401912976, return_parsed=False)
            stints = wbb_live_stints(helper_wbb_play_by_play(game), helper_wbb_player_box(game, allow_partial=True))
            stints.filter(pl.col("on_floor") == True).select("team_id", "athlete_id", "seconds", "plus_minus")

        See Also:
            * `wehoop`_ -- women's basketball in R

        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    out = live_stints(plays, player_box, regulation_periods=4)
    return _as_pandas(out) if return_as_pandas else out
