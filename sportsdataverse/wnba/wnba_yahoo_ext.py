"""Yahoo Sports WNBA play-by-play (``yahoo_wnba_pbp``).

A thin wrapper over the shared :mod:`sportsdataverse._yahoo_basketball` reader, with the same
``return_parsed`` / ``return_as_pandas`` contract as the Fox and ESPN wrappers.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Dict, Literal, Union, overload

if TYPE_CHECKING:
    import pandas as pd

import polars as pl

from sportsdataverse._yahoo_basketball import yahoo_basketball_pbp

__all__ = ["yahoo_wnba_pbp"]


@overload
def yahoo_wnba_pbp(
    game_id: str, *, return_parsed: Literal[False], return_as_pandas: bool = ..., **kwargs: Any
) -> Dict[str, Any]: ...
@overload
def yahoo_wnba_pbp(
    game_id: str, *, return_parsed: Literal[True] = ..., return_as_pandas: Literal[True], **kwargs: Any
) -> "pd.DataFrame": ...
@overload
def yahoo_wnba_pbp(
    game_id: str, *, return_parsed: Literal[True] = ..., return_as_pandas: Literal[False] = ..., **kwargs: Any
) -> pl.DataFrame: ...
def yahoo_wnba_pbp(
    game_id: str, *, return_parsed: bool = True, return_as_pandas: bool = False, **kwargs: Any
) -> Union[pl.DataFrame, "pd.DataFrame", Dict[str, Any]]:
    """Yahoo WNBA play-by-play, one row per play, oldest first.

    Yahoo leaves earlier versions of a play in its list, mostly fouls and turnovers. They are kept and
    marked ``is_repeat``: filter them out before counting anything.

    Against the WNBA's own box score, 98% of team totals match over 112 games from 2015 to 2026, and at least
    93% in every season. The usual miss is one or two fouls or turnovers in 2025 and 2026 games.

    Args:
        game_id: Dotted Yahoo game id (e.g. ``"wnba.g.20260919018"``). ``load_wnba_schedule_crosswalk`` maps ESPN ids to it.
        return_parsed: If ``True`` (default) read the plays into a DataFrame; if ``False`` return the
            raw JSON ``dict``.
        return_as_pandas: If ``True`` return a pandas DataFrame; otherwise polars. Ignored when
            ``return_parsed=False``.
        **kwargs: Forwarded to the underlying HTTP getter.

    Returns:
        A polars DataFrame by default (pandas when ``return_as_pandas=True``), with zero rows and the
        same columns when Yahoo has no plays for the game; the raw ``playbookBoxscore`` JSON ``dict``
        when ``return_parsed=False``.

    Raises:
        NoDataError: Yahoo answered 404.
        AssetFetchError: The fetch failed after retries, or the body was empty or unreadable.

    Example:
        Personal fouls by player::

            import polars as pl
            from sportsdataverse.wnba import yahoo_wnba_pbp

            plays = yahoo_wnba_pbp("wnba.g.20260919018").filter(pl.col("is_repeat") == False)
            fouls = plays.filter(pl.col("foul_type").is_not_null() & (pl.col("is_technical") == False))
            fouls.group_by("player_name").len()

    See Also:
        - ``fox_wnba_pbp`` — Fox's plays of the same games.
        - ``load_wnba_schedule_crosswalk`` — game ids across sources.
    """
    return yahoo_basketball_pbp(
        game_id, college=False, return_parsed=return_parsed, return_as_pandas=return_as_pandas, **kwargs
    )
