"""Women's college basketball SoS / Quad résumé / Wins Above Bubble.

Thin shim over :mod:`sportsdataverse.mbb.mbb_strength_of_schedule` -- the
résumé math is league-agnostic (quad thresholds, HFA, and the bubble AdjEM
come from ``LEAGUE_CONSTANTS["womens"]``); the frame-level core is
re-exported **by reference**.

Example:
    Quick start::

        from sportsdataverse.wbb.wbb_strength_of_schedule import wbb_strength_of_schedule
        resume = wbb_strength_of_schedule([2024])

See Also:
    * `wehoop <https://wehoop.sportsdataverse.org>`_ -- women's basketball (R)
"""

from __future__ import annotations

import datetime
from collections.abc import Iterable

import pandas as pd
import polars as pl

from sportsdataverse.mbb.mbb_net_formula import NetMethod

from sportsdataverse.mbb.mbb_strength_of_schedule import (
    mbb_strength_of_schedule,
    strength_of_schedule,
)

__all__ = [
    "strength_of_schedule",
    "wbb_strength_of_schedule",
]


def wbb_strength_of_schedule(
    seasons: list[int],
    *,
    as_of_date: datetime.date | None = None,
    ineligible: Iterable[str] | None = None,
    net_method: NetMethod = "auto",
    net_weight: float | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Women's daily ``strength_of_schedule`` table: records, SoS, quad résumé, WAB, RPI and a NET estimate.

    Delegates to :func:`sportsdataverse.mbb.mbb_strength_of_schedule.mbb_strength_of_schedule` with ``league="womens"`` (WBB loaders, women's constants and quad ranges; RPI location weights from 2011-12).

    Args:
        seasons: Seasons to compute (e.g. ``[2024]``).
        as_of_date: Only use games strictly before this date; ``None`` uses every
            completed game.
        ineligible: Team ids barred from the NCAA tournament (sets ``eligible``); ``None``
            (default) reads the bundled list for each season.
        net_method: How the NET estimate (and so the quads) is made. ``"auto"`` (default) uses
            the early-season blend before December 1 of the season and the NCAA's formula from
            December 1 on; women's seasons before 2021 always use the blend. ``"blend"`` or
            ``"formula"`` forces one on any date and raises if it cannot run. ``"blend"`` gives
            the numbers this function returned before the formula existed. The result's ``net_method`` column
            says which was used. On the day ``"auto"`` switches, ranks move about 15 places on
            average. See :func:`~sportsdataverse.mbb.mbb_college_season.net_estimate`.
        net_weight: Your own weight for the formula, in place of the bundled one
            (:func:`~sportsdataverse.mbb.mbb_net_formula.fit_net_formula_weight` fits one from an
            official ranking); one season at a time. Refused with ``"blend"``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per Division I (season, team_id) -- see the mbb core for the full
        contract. The last three columns, ``net_method``, ``net_weight`` and
        ``net_weight_source``, say how the NET estimate was made.

    Example:
        Quick start::

            from sportsdataverse.wbb import wbb_strength_of_schedule
            wbb_strength_of_schedule([2024]).sort("rpi_rank").head(20)
            wbb_strength_of_schedule([2024], net_method="blend")  # the numbers from before the formula
    """
    if return_as_pandas:
        return mbb_strength_of_schedule(
            seasons,
            as_of_date=as_of_date,
            league="womens",
            ineligible=ineligible,
            net_method=net_method,
            net_weight=net_weight,
            return_as_pandas=True,
        )
    return mbb_strength_of_schedule(
        seasons,
        as_of_date=as_of_date,
        league="womens",
        ineligible=ineligible,
        net_method=net_method,
        net_weight=net_weight,
    )
