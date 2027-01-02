"""Strength of schedule, NET-style Quad résumé, and Wins Above Bubble.

Phase 4 of the MBB/WBB prediction & tournament stack. Consumes the
opponent-adjusted ratings (``mbb_team_ratings``) and a season's completed
games; produces the per-team résumé the selection/bracketology phases rank
teams by. League-specific quad thresholds and the bubble AdjEM live in
:func:`sportsdataverse.mbb.mbb_prediction_constants.get_constants`.
"""

from __future__ import annotations

import datetime
from collections.abc import Iterable
from typing import Literal, overload

import pandas as pd
import polars as pl

from sportsdataverse._common.ratings import align_team_ids
from sportsdataverse.mbb.mbb_net_formula import NetMethod
from sportsdataverse.mbb.mbb_prediction_constants import get_constants

__all__ = [
    "mbb_strength_of_schedule",
    "strength_of_schedule",
]

_SOS_SCHEMA = {
    "season": pl.Int64,
    "team_id": pl.Utf8,
    "sos": pl.Float64,
    "sos_rank": pl.Int64,
    "wab": pl.Float64,
    "quad1_w": pl.Int64,
    "quad1_l": pl.Int64,
    "quad2_w": pl.Int64,
    "quad2_l": pl.Int64,
    "quad3_w": pl.Int64,
    "quad3_l": pl.Int64,
    "quad4_w": pl.Int64,
    "quad4_l": pl.Int64,
    "quality_wins": pl.Int64,
}


def _team_game_long(results: pl.DataFrame) -> pl.DataFrame:
    """Two rows per game with a result: each side's (team, opp, venue, won).

    ESPN scores a future, canceled or postponed game 0-0, and a suspended one keeps the score it stopped at:
    only ``status_type_completed``, when the schedule has it, tells the last apart.
    """
    if "status_type_completed" in results.columns:
        results = results.filter(pl.col("status_type_completed").cast(pl.Boolean))
    base = results.filter(pl.col("home_score") != pl.col("away_score")).select(
        "game_id",
        pl.col("season").cast(pl.Int64),
        pl.col("home_team_id"),
        pl.col("away_team_id"),
        (pl.col("home_score") > pl.col("away_score")).alias("home_won"),
        pl.col("neutral_site").cast(pl.Boolean),
    )
    home = base.select(
        "game_id",
        "season",
        pl.col("home_team_id").alias("team_id"),
        pl.col("away_team_id").alias("opp_team_id"),
        pl.col("home_won").alias("won"),
        pl.when(pl.col("neutral_site") == True).then(pl.lit("neutral")).otherwise(pl.lit("home")).alias("venue"),  # noqa: E712
    )
    away = base.select(
        "game_id",
        "season",
        pl.col("away_team_id").alias("team_id"),
        pl.col("home_team_id").alias("opp_team_id"),
        (pl.col("home_won") == False).alias("won"),  # noqa: E712
        pl.when(pl.col("neutral_site") == True).then(pl.lit("neutral")).otherwise(pl.lit("away")).alias("venue"),  # noqa: E712
    )
    return pl.concat([home, away])


def strength_of_schedule(
    results: pl.DataFrame,
    ratings: pl.DataFrame,
    *,
    league: str = "mens",
) -> pl.DataFrame:
    """Per-team SoS + Quad 1-4 record + WAB from completed games and ratings.

    Args:
        results: Games with ``game_id, season, home_team_id,
            away_team_id, home_score, away_score, neutral_site``. Games without a result
            (null or equal scores, which is how ESPN ships one not played) are ignored, and so are
            games ``status_type_completed`` marks unfinished, when that column is there.
        ratings: One row per team and season with ``season, team_id, adj_em, rank``
            (the :func:`mbb_team_ratings` output). ``results``' team ids (or ESPN's
            ``home_id`` / ``away_id``) are cast to the dtype of ``ratings['team_id']``.
        league: ``"mens"`` or ``"womens"`` (quad thresholds, HFA, bubble EM).

    Returns:
        One row per (season, team_id): ``season, team_id, sos, sos_rank, wab,
        quad1_w .. quad4_l, quality_wins``. ``sos`` is the mean opponent
        ``adj_em`` (rank 1 = hardest schedule); quads follow the NET
        venue-adjusted opponent-rank thresholds; ``quality_wins`` is Quad-1 +
        Quad-2 wins; ``wab`` is actual wins minus a bubble-quality team's
        expected wins against the same schedule. Empty input returns the
        schema with zero rows.

    Raises:
        ValueError: If a team id in ``results`` has no safe cast to ``ratings['team_id']``'s dtype.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_strength_of_schedule import strength_of_schedule
            resume = strength_of_schedule(results, ratings)
    """
    results = align_team_ids(results, ratings, label="strength_of_schedule")
    if results.height == 0:
        return pl.DataFrame(schema=_SOS_SCHEMA)

    c = get_constants(league)
    thr = c.quad_thresholds
    # Seasonless ratings describe a single snapshot. When ratings carry
    # seasons, joining on team alone counts each opponent once per year.
    opponents = ratings.select(
        pl.col("team_id").alias("opp_team_id"),
        pl.col("adj_em").alias("opp_adj_em"),
        pl.col("rank").alias("opp_rank"),
        *([pl.col("season").cast(pl.Int64)] if "season" in ratings.columns else []),
    )
    keys = ["season", "opp_team_id"] if "season" in opponents.columns else ["opp_team_id"]
    long = _team_game_long(results).join(opponents, on=keys, how="inner", validate="m:1")
    bound = {
        q: pl.col("venue").replace_strict({v: thr[v][q] for v in thr}, return_dtype=pl.Int64)
        for q in ("q1", "q2", "q3")
    }
    long = long.with_columns(
        pl.when(pl.col("opp_rank") <= bound["q1"])
        .then(1)
        .when(pl.col("opp_rank") <= bound["q2"])
        .then(2)
        .when(pl.col("opp_rank") <= bound["q3"])
        .then(3)
        .otherwise(4)
        .alias("quad")
    )

    # bubble expected win prob per game, from the bubble team's perspective
    hfa_adj = pl.when(pl.col("venue") == "home").then(c.hfa).when(pl.col("venue") == "away").then(-c.hfa).otherwise(0.0)
    bubble_margin = c.em_scale * (c.bubble_adj_em - pl.col("opp_adj_em")) + hfa_adj
    long = long.with_columns(
        ((bubble_margin / c.margin_sd).map_batches(_norm_cdf, return_dtype=pl.Float64)).alias("p_bubble")
    )

    agg = [
        pl.col("opp_adj_em").mean().alias("sos"),
        (pl.col("won").cast(pl.Int64).sum() - pl.col("p_bubble").sum()).alias("wab"),
    ]
    for q in (1, 2, 3, 4):
        agg.append(((pl.col("quad") == q) & (pl.col("won") == True)).cast(pl.Int64).sum().alias(f"quad{q}_w"))  # noqa: E712
        agg.append(((pl.col("quad") == q) & (pl.col("won") == False)).cast(pl.Int64).sum().alias(f"quad{q}_l"))  # noqa: E712

    return (
        long.group_by("season", "team_id")
        .agg(agg)
        .with_columns(
            pl.col("sos").rank(method="min", descending=True).over("season").cast(pl.Int64).alias("sos_rank"),
            (pl.col("quad1_w") + pl.col("quad2_w")).alias("quality_wins"),
        )
        .select(*_SOS_SCHEMA)
        .sort("season", "sos_rank", "team_id")
    )


def _norm_cdf(s: pl.Series) -> pl.Series:
    from scipy.stats import norm

    return pl.Series(norm.cdf(s.to_numpy()))


@overload
def mbb_strength_of_schedule(
    seasons: list[int],
    *,
    as_of_date: datetime.date | None = None,
    league: str = "mens",
    ineligible: Iterable[str] | None = None,
    net_method: NetMethod = "auto",
    net_weight: float | None = None,
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...


@overload
def mbb_strength_of_schedule(
    seasons: list[int],
    *,
    as_of_date: datetime.date | None = None,
    league: str = "mens",
    ineligible: Iterable[str] | None = None,
    net_method: NetMethod = "auto",
    net_weight: float | None = None,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


def mbb_strength_of_schedule(
    seasons: list[int],
    *,
    as_of_date: datetime.date | None = None,
    league: str = "mens",
    ineligible: Iterable[str] | None = None,
    net_method: NetMethod = "auto",
    net_weight: float | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """The daily ``strength_of_schedule`` table: records, SoS, quad résumé, WAB, RPI and a NET estimate.

    Loads the released ESPN schedule and team box per season and builds
    :func:`~sportsdataverse.mbb.mbb_college_season.season_resume` from the games strictly
    before ``as_of_date``: opponent-adjusted ratings, SoS (mean opponent AdjEM), WAB, the
    NCAA Quad 1-4 record (opponents ranked by the NET estimate), the NCAA RPI
    (25% WP / 50% OWP / 25% OOWP, location-weighted WP) and the NET estimate. From December 1
    of a season the estimate is the NCAA's own two-part formula rebuilt from results and box
    scores (:mod:`sportsdataverse.mbb.mbb_net_formula`), which lands within two places of the
    official rank for nearly every team. Before December 1, and always for men's seasons before
    2024 and women's before 2021, it is the early-season blend ``0.8 * z(AdjEM) + 0.2 * z(WAB)``,
    both rated without the preseason prior as the real NET has none (so with a prior they differ
    from ``adj_em`` / ``wab``; a team with no box score yet keeps its prior rating, z-scores
    included). ``net_method`` chooses between them, and the ``net_method`` column says which one
    made each row. Division I teams only; RPI, SoS, WAB and the quads count Division I games only.

    Args:
        seasons: Seasons to compute (e.g. ``[2024]``).
        as_of_date: Only use games strictly before this date; ``None`` uses every completed
            game. Applies to every season in ``seasons``.
        league: ``"mens"`` or ``"womens"``.
        ineligible: Team ids barred from the NCAA tournament (sets ``eligible``); ``None``
            (default) reads the bundled list for each season.
        net_method: How the NET estimate (and so the quads) is made. ``"auto"`` (default) uses
            the early-season blend before December 1 of the season and the NCAA's formula from
            December 1 on; men's seasons before 2024 and women's before 2021 always use the blend. ``"blend"`` or ``"formula"`` forces one
            on any date and raises if it cannot run. ``"blend"`` gives the numbers this
            function returned before the formula existed. The result's ``net_method`` column
            says which was used. On the day ``"auto"`` switches, ranks move about 15 places on
            average. See :func:`~sportsdataverse.mbb.mbb_college_season.net_estimate`.
        net_weight: Your own weight for the formula, in place of the bundled one
            (:func:`~sportsdataverse.mbb.mbb_net_formula.fit_net_formula_weight` fits one from an
            official ranking); one season at a time. Refused with ``"blend"``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per Division I (season, team_id), best ``net_estimate_rank`` first. The
        ``_rank`` / ``_pct`` columns (1 is best, average ties, within the season) and
        ``_n`` (the Division I games behind each number; all games for ``adj_em``) follow
        BB-D2's league-context grammar. The last three columns are ``net_method`` (``"blend"``
        or ``"formula"``, the method behind ``net_estimate`` and the quads), ``net_weight`` (the
        formula's weight) and ``net_weight_source`` (``"bundled"``, ``"carried_forward"`` for a
        season not yet checked against an official ranking, or ``"explicit"``).

    Raises:
        ValueError: For an unknown ``net_method``, a ``net_weight`` with ``"blend"`` or with
            more than one season.
        InsufficientInputError: If the formula is asked for, or picked by ``"auto"``, and
            cannot run (too few box scores). ``"auto"`` does not fall back to the blend.

    Example:
        Quick start::

            from sportsdataverse.mbb import mbb_strength_of_schedule
            resume = mbb_strength_of_schedule([2024])

        Choosing the NET method::

            sos = mbb_strength_of_schedule([2027])                        # default: "auto"
            sos = mbb_strength_of_schedule([2027], net_method="blend")    # the early-season method, on any date
            sos = mbb_strength_of_schedule([2027], net_method="formula")  # the NCAA's formula, on any date
            sos.select("season", "net_method", "net_weight").unique()     # which method, and the formula's weight

        Pipeline next step (one line)::

            resume.sort("rpi_rank").head(25)

    See Also:
        * `hoopR <https://hoopR.sportsdataverse.org>`_ -- men's basketball (R)
        * `wehoop <https://wehoop.sportsdataverse.org>`_ -- women's basketball (R)
    """
    from sportsdataverse.mbb.mbb_college_season import _check_net_options, load_season_inputs

    _check_net_options(net_method, net_weight)  # before the first download, whatever the first season is
    if net_weight is not None and len(set(seasons)) > 1:
        raise ValueError("net_weight belongs to one season: pass one season at a time with it")
    out = pl.concat(
        [
            load_season_inputs(
                s,
                as_of_date=as_of_date,
                league=league,
                ineligible=ineligible,
                net_method=net_method,
                net_weight=net_weight,
            ).resume
            for s in seasons
        ]
    )
    return out.to_pandas() if return_as_pandas else out
