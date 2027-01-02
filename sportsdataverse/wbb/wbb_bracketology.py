"""Women's college basketball bracketology.

Thin shim over :mod:`sportsdataverse.mbb.mbb_bracketology` -- the résumé
blend, field selection, and seeding are league-agnostic; the WBB loaders and
women's constants are selected via ``league="womens"``. The frame-level core
is re-exported **by reference**.

Example:
    Quick start::

        from sportsdataverse.wbb.wbb_bracketology import wbb_bracketology
        field = wbb_bracketology(2024)

See Also:
    * `wehoop <https://wehoop.sportsdataverse.org>`_ -- women's basketball (R)
"""

from __future__ import annotations

import datetime
from collections.abc import Iterable

import pandas as pd
import polars as pl

from sportsdataverse.mbb.mbb_net_formula import NetMethod

from sportsdataverse.mbb.mbb_bracketology import mbb_bracketology, project_bracket

__all__ = [
    "project_bracket",
    "wbb_bracketology",
]


def wbb_bracketology(
    season: int,
    *,
    as_of_date: datetime.date | None = None,
    ineligible: Iterable[str] | None = None,
    net_method: NetMethod = "auto",
    net_weight: float | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Women's daily ``bracketology`` table: the projected field, seeds and bubble.

    Delegates to :func:`sportsdataverse.mbb.mbb_bracketology.mbb_bracketology` with ``league="womens"`` (WBB loaders + women's constants).

    Args:
        season: Season to project (e.g. ``2024``).
        as_of_date: Only use games strictly before this date; ``None`` uses
            every completed game.
        ineligible: Team ids barred from the NCAA tournament (in 2024, Southern
            Indiana won the OVC final while reclassifying; UT Martin took the bid). ``None``
            (default) reads the bundled list.
        net_method: How the NET estimate (and so the quads) is made. ``"auto"`` (default) uses
            the early-season blend before December 1 of the season and the NCAA's formula from
            December 1 on; women's seasons before 2021 always use the blend. ``"blend"`` or
            ``"formula"`` forces one on any date and raises if it cannot run. ``"blend"`` gives
            the numbers this function returned before the formula existed. The result's ``net_method`` column
            says which was used. On the day ``"auto"`` switches, ranks move about 15 places on
            average. See :func:`~sportsdataverse.mbb.mbb_college_season.net_estimate`.
        net_weight: Your own weight for the formula, in place of the bundled one
            (:func:`~sportsdataverse.mbb.mbb_net_formula.fit_net_formula_weight` fits one from an
            official ranking). Refused with ``"blend"``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per Division I team -- see the mbb core for the full contract. The last column,
        ``net_method``, names the method behind the NET ranks and quads.

    Example:
        Quick start::

            from sportsdataverse.wbb import wbb_bracketology
            field = wbb_bracketology(2024)
    """
    if return_as_pandas:
        return mbb_bracketology(
            season,
            as_of_date=as_of_date,
            league="womens",
            ineligible=ineligible,
            net_method=net_method,
            net_weight=net_weight,
            return_as_pandas=True,
        )
    return mbb_bracketology(
        season,
        as_of_date=as_of_date,
        league="womens",
        ineligible=ineligible,
        net_method=net_method,
        net_weight=net_weight,
    )
