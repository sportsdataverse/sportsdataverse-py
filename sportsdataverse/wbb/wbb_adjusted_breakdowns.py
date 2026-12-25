"""Women's college basketball opponent-adjusted team rates.

Thin shim over :mod:`sportsdataverse.mbb.mbb_adjusted_breakdowns` with ``league="womens"`` (the WBB schedule and
box releases, the rates published for the women's game and their shrinkage). Callers of the frame-level
:func:`sportsdataverse.mbb.mbb_adjusted_breakdowns.adjusted_breakdowns` pass ``league="womens"``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal, overload

from sportsdataverse.mbb.mbb_adjusted_breakdowns import mbb_adjusted_breakdowns

if TYPE_CHECKING:
    from collections.abc import Sequence

    import pandas as pd
    import polars as pl

# Only the league-bound entry point: the frame-level engine defaults to the men's published rates.
__all__ = ["wbb_adjusted_breakdowns"]


@overload
def wbb_adjusted_breakdowns(
    seasons: int | list[int], *, metrics: Sequence[str] | None = ..., return_as_pandas: Literal[False] = ...
) -> pl.DataFrame: ...


@overload
def wbb_adjusted_breakdowns(
    seasons: int | list[int], *, metrics: Sequence[str] | None = ..., return_as_pandas: Literal[True]
) -> pd.DataFrame: ...


def wbb_adjusted_breakdowns(
    seasons: int | list[int],
    *,
    metrics: Sequence[str] | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Women's season opponent-adjusted team rates, shrunk toward the league mean.

    Delegates to :func:`sportsdataverse.mbb.mbb_adjusted_breakdowns.mbb_adjusted_breakdowns` with
    ``league="womens"``.

    Args:
        seasons: A season (e.g. ``2025`` = 2024-25) or list of seasons. ESPN's women's box has no turnovers
            before 2009.
        metrics: Rates to return, in that order (default: every published one): ``"efg"``, ``"orb"``,
            ``"three_share"``.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per (season, team) rated: ``season``, ``team_id``, ``team``, then ``<rate>_<side>_raw``,
        ``_adj``, ``_shrunk`` (the display value), ``_n`` and ``_rank`` for ``efg`` and ``orb`` on both sides
        (``off`` = the team's own, ``def`` = what it allowed) and ``three_share`` allowed.

    Example:
        Quick start::

            from sportsdataverse.wbb import wbb_adjusted_breakdowns
            bd = wbb_adjusted_breakdowns(2025)
            bd.sort("orb_off_rank").select("team", "orb_off_raw", "orb_off_adj", "orb_off_shrunk").head()
    """
    if return_as_pandas:
        return mbb_adjusted_breakdowns(seasons, league="womens", metrics=metrics, return_as_pandas=True)
    return mbb_adjusted_breakdowns(seasons, league="womens", metrics=metrics)
