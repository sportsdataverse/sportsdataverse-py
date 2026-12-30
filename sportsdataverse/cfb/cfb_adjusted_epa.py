"""Opponent-adjusted EPA (ridge / RAPM-style) for college football play-by-play.

Reusable estimation primitives that separate a team's per-play EPA from its
schedule with a ridge regression on offense/defense team indicators (plus
home-field) -- the "Binion Box Score" opponent adjustment, lifted out of the
data-build layer so any caller can run it on a supplied frame.

Two entry points:

* :func:`cfb_adjusted_epa` -- one row per team for a whole season (the season
  figure used by the team-summary tables). The ridge is fit on the full season,
  so per-team values are in-sample/descriptive.
* :func:`cfb_adjusted_epa_by_game` -- one row per team-game, **walk-forward /
  point-in-time**: each week is adjusted using opponent strengths fit only on
  *prior* weeks. Leak-free, so the values are valid as in-season power-rating or
  model inputs (week 1 has no prior, so its adjustments are null; not-yet-seen
  opponents fall back to the league baseline, i.e. an average team).

Neither is a bundled model artifact (unlike the EP/WP/QBR ``.ubj`` files): the
ridge is fit *in-sample on team dummies*, so the coefficients *are* that window's
team strengths -- nothing to persist or apply to a different season. Faithful
port of cfbfastR's ``adjust_epa`` / ``cfbfastR-cfb-data`` ``espn_cfb_15``.

Required input columns (a cfbfastR-schema pbp frame): ``game_id``, ``pos_team``,
``pos_team_id``, ``def_pos_team_id``, ``home``, ``neutral_site``, ``EPA``,
``pass``, ``rush``, ``period``, ``pos_score_diff_start`` (plus ``week`` and
``seasonType`` for the by-game variant).

Which plays count: every pass and rush play that is not garbage time by the
score-margin rule CFB advanced stats use
(:func:`sportsdataverse.cfb.cfb_opponent_adjust.flag_garbage_time`: the margin at
the snap is above 43 / 37 / 27 / 21 in Q1 / Q2 / Q3 / Q4 and overtime). The same
plays fit the opponent strengths AND make up each team's own per-game EPA, so a
blowout of a weak team is not scored on garbage the strength fit never saw. On a
10-season backtest (2014-2023; ratings walk-forward, through week w-1 predicting
week w margins; the margin model's 2 coefficients fit leave-one-season-out) this beat the previous design (``0.05 <= wp_before_naive <= 0.95`` for
the strengths, own EPA on every play) by 0.19 points of MAE, 95% CI
[0.10, 0.29] over (season, week) clusters, and no season was significantly
worse (``tools/validation/cfb_garbage_rule_walkforward.py``). The WP band
dropped 24% of plays, many while the game was within three scores; the margin
rule drops about 9%, none in a one-score game.

``method="pre598"`` keeps the fit these functions used before sportsdataverse-py
#598, unchanged: ``0.1 <= wp_before <= 0.9``,
the standardized dropped-reference-level ridge at lambda 0.035, and weeks ordered
by ``week`` alone, with a team's own EPA on every play. It reads ``wp_before``
instead of ``period`` / ``pos_score_diff_start`` and does not need ``seasonType``.
The current fit also passed its NFL pre-registered test: on NFL regular seasons 2014-2023 (walk-forward) it beat
pre598 by 0.088 points of MAE, 95% CI [0.015, 0.170], and by 0.127 on the 2024-2025 holdout. nfl-data's NFL team
summaries now use ``method="current"`` (:func:`sportsdataverse.nfl.nfl_adjusted_epa_ledger` is its NFL ledger);
pre598 is kept only to reproduce older output.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Literal, overload

import numpy as np
import polars as pl

from sportsdataverse.cfb.cfb_opponent_adjust import flag_garbage_time

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["cfb_adjusted_epa", "cfb_adjusted_epa_by_game", "cfb_adjusted_epa_ledger"]

# Ridge penalty, PER OBSERVATION -- `dropped_level_ridge` forms the sklearn
# penalty as `alpha = ridge_lambda * n_plays`.
#
# This was 325.0, ported from cfbfastR's glmnet call at `cv$lambda[[1]]`. Two
# things were wrong with carrying that number across:
#   1. `cv$lambda[[1]]` is the LARGEST lambda in glmnet's grid, which by
#      construction is the value at which the null model wins -- every
#      coefficient shrunk to zero.
#   2. glmnet's lambda and sklearn's alpha are not the same parameter, and the
#      solve multiplies by n on top, so 325 became alpha = 2.1e7 on a 64k-play
#      season.
# The result was a no-op: fitted team strengths spanned 0.0008 EPA/play across
# all of FBS, and `spearman(raw_off_epa, adjusted_off_epa)` was 0.999982 -- the
# "adjustment" did not reorder a single team, so G5 teams kept full credit for
# weak schedules (Toledo 8th, James Madison 5th) while P5 teams were buried
# (Florida 114th).
#
# 0.02 is tuned, not guessed: swept over five seasons (2021-2025) against ESPN
# FPI joined on team_id (no name matching), scoring each lambda per season and
# ranking by the MEAN, so a value that only wins on one year cannot take it.
# Mean Spearman across those seasons:
#
#     lambda   10     2.0    0.5    0.2    0.1    0.05   0.035  0.03   0.02   1e-4
#     rho      .792   .809   .848   .893   .917   .929   .9303  .930   .9307  .927
#
# The curve is flat across [0.001, 0.05] (spread 0.004), so the precise value
# matters far less than not being anywhere near 325. 0.035 is chosen over the
# nominal 0.02 peak because the two are statistically tied on the mean (.9303 vs
# .9307) while 0.035 has the better WORST season (.9015 vs .9013) AND clears the
# PFF-grade oracle gate, which 0.02 fails (0.7437 vs a 0.75 floor). PFF is a
# player-grade aggregation rather than play-level EPA, so it prefers slightly
# more shrinkage; 0.035 is the value that satisfies FPI, SP+ and PFF at once
# rather than optimizing one oracle into another's red.
#
# Cross-checked for 2025 against four independent oracles (SP+, FEI, F+, FPI),
# which agree with each other at 0.967-0.990: the old default scored rho 0.794
# with a mean rank error of 20 places; the tuned value scores ~0.96 with ~8.
# See tests/cfb/test_ridge_lambda_calibration.py.
#
# That tuning ran on the standardized fit (`dropped_level_ridge`), where a team
# with n_t plays is penalized by ~lambda * n_t: its own data weight scales the
# same way, so EVERY team shrank by the same 1/(1+lambda) ~ 3%, whether it
# rested on 500 plays or 1. In-season that is the whole board: 2026 week 4 rated
# Washington's offense +2.2 EPA/play from 9 competitive plays and put Utah State
# and Washington State (raw 124th/123rd, both had played Washington) 1st and
# 2nd. `_fit_team_strengths` keeps lambda but charges it in PLAYS: the penalty
# is `lambda * _TEAM_SEASON_PLAYS` for every team. `_RIDGE_LAMBDA` stays the
# standardized fit's calibrated value (`cfb_ratings`, the calibration test);
# adjusted EPA uses `_ADJ_EPA_LAMBDA` below.
_RIDGE_LAMBDA = 0.035

# Offensive pass/rush plays per FBS team in a full FBS-vs-FBS season inside the
# 0.05 <= wp_before_naive <= 0.95 band this fit used until 2026-11-25: the MEAN
# of the per-season medians 595.5 / 571 / 564 (2019 / 2021 / 2022) is 576.8,
# rounded to 577. With lambda 0.075 it fixes the penalty at ~43 plays. The margin
# rule keeps more plays (medians 742 / 708 / 693), so a full season now keeps
# ~94% of its signal instead of ~93%; the 43-play penalty was carried over, not
# re-tuned, and it is the one the 2014-2023 margin-rule walk-forward ran with.
# Reproduce the #598 numbers with tools/validation/cfb_adjusted_epa_eval.py.
_TEAM_SEASON_PLAYS = 577.0

# Adjusted-EPA penalty per play of a full team season: ~43 plays, so a team keeps
# n / (n + 43) of its own signal (~93% at a full season, ~2% at 1 play). Owner's
# choice, from a sweep on 2019/2021/2022. The sweep target is a CONSISTENCY check,
# not accuracy: from week 4 on, the week-W adjusted order must agree with that
# season's final ADJUSTED order at least as well as raw EPA/play does. That final
# order is the method's own output, so the target is partly circular. Every lambda
# in 0.025-0.3 met it on those seasons; 0.075 has the widest margin (+0.029).
# Out of sample (week-W rating gap vs the rest of the season's per-game net EPA
# margins, paired on the same games, game-clustered bootstrap) adjusted is NOT
# better than raw EPA/play in weeks 3-6 of 2023-2025: worse in 2023 weeks 3-4,
# a wash (95% CI spans 0) elsewhere; it clearly beats the pre-#598 method.
# Heavier shrinkage moves full seasons further from the FPI-calibrated 0.035
# (Spearman 0.984 vs the published values on the train seasons).
_ADJ_EPA_LAMBDA = 0.075

# Plays that fit the opponent strengths and form each team's own EPA: not
# garbage time by `flag_garbage_time` on the margin at the snap. Keeps 90-92% of
# FBS-vs-FBS pass/rush plays in every season 2014-2026, and every team-game keeps
# plays on both sides (0 of 38,620 lose all of them). `pos_score_diff_start` has
# no nulls in 2014-2026; a null margin counts as not garbage (`flag_garbage_time`).
_GARBAGE_MARGIN_COL = "pos_score_diff_start"

_REQUIRED_COLUMNS = (
    "game_id",
    "pos_team",
    "pos_team_id",
    "def_pos_team_id",
    "home",
    "neutral_site",
    "EPA",
    "pass",
    "rush",
    "wp_before",
)
_BY_GAME_REQUIRED = (*_REQUIRED_COLUMNS, "week")
# `_REQUIRED_COLUMNS` / `_prepare` defaults stay on `wp_before` for `cfb_ratings`.
_ADJ_REQUIRED = (*_REQUIRED_COLUMNS[:-1], "period", _GARBAGE_MARGIN_COL)
_ADJ_BY_GAME_REQUIRED = (*_ADJ_REQUIRED, "week", "seasonType")

_BY_GAME_COLUMNS = (
    "game_id",
    "week",
    "team_id",
    "opponent_id",
    "pos_team",
    "raw_off_epa",
    "adj_off_epa",
    "raw_def_epa",
    "adj_def_epa",
    "off_strength_faced",
    "def_strength_faced",
    "net_adj_epa",
)
_EMPTY_OFFENSE = pl.DataFrame(schema={"team_id": pl.Utf8, "adjmodelOff": pl.Float64})
_EMPTY_DEFENSE = pl.DataFrame(schema={"team_id": pl.Utf8, "adjmodelDef": pl.Float64})


def _rank(col: str, *, descending: bool) -> pl.Expr:
    """R ``rank()`` -- average ties, ``na.last=TRUE`` (NA rows get trailing ranks)."""
    c = pl.col(col)
    base = c.rank(method="average", descending=descending)
    n_nonnull = c.is_not_null().sum()
    null_trail = (n_nonnull + c.is_null().cum_sum()).cast(pl.Float64)
    return pl.when(c.is_null()).then(null_trail).otherwise(base)


def _method_lambda(method: str, ridge_lambda: float | None) -> float:
    """Validate ``method``; ``ridge_lambda`` or that method's default (0.035 pre598, 0.075 current)."""
    if method not in ("current", "pre598"):
        raise ValueError(f"cfb_adjusted_epa: method must be 'current' or 'pre598', got {method!r}")
    if ridge_lambda is not None:
        return ridge_lambda
    return _RIDGE_LAMBDA if method == "pre598" else _ADJ_EPA_LAMBDA


def _prepare(
    plays: pl.DataFrame | pd.DataFrame,
    required: tuple[str, ...],
    fit_wp: tuple[str, float, float] | None = ("wp_before", 0.1, 0.9),
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Validate + build the ``base`` (EPA pass/rush) and ``clean`` (kept plays + hfa) frames.

    ``fit_wp`` is a ``(column, lo, hi)`` win-probability band (``method="pre598"``);
    ``None`` keeps the plays that are not garbage time by the score-margin rule.
    """
    df = pl.from_pandas(plays) if not isinstance(plays, pl.DataFrame) else plays
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise KeyError(f"cfb_adjusted_epa: plays is missing required columns {missing}")
    # NaN is non-null in Polars and would poison both counts and the ridge fit.
    base = df.filter(pl.col("EPA").is_finite() & ((pl.col("pass") == 1) | (pl.col("rush") == 1))).with_columns(
        pos_team_id=pl.col("pos_team_id").cast(pl.Utf8),
        def_pos_team_id=pl.col("def_pos_team_id").cast(pl.Utf8),
        game_id=pl.col("game_id").cast(pl.Utf8),
    )
    if fit_wp is None:
        flagged = flag_garbage_time(
            base.with_columns(_abs_margin=pl.col(_GARBAGE_MARGIN_COL).abs()), margin_col="_abs_margin"
        )
        kept = flagged.filter(pl.col("garbage_time") == False).drop("_abs_margin", "garbage_time")  # noqa: E712
    else:
        wp_col, lo, hi = fit_wp
        kept = base.filter(pl.col(wp_col).is_between(lo, hi))
    clean = kept.with_columns(
        hfa=pl.when(pl.col("neutral_site") == True)  # noqa: E712
        .then(pl.lit(0))
        .when(pl.col("pos_team") == pl.col("home"))
        .then(pl.lit(1))
        .otherwise(pl.lit(-1))
    )
    return base, clean


def _fit_opponent_ridge(clean: pl.DataFrame, ridge_lambda: float) -> tuple[pl.DataFrame, pl.DataFrame, float]:
    """Fit the offense/defense ridge on competitive plays -> (offense, defense, intercept).

    ``offense``/``defense`` carry one row per team. ``model.matrix`` drops the first
    factor level from the DESIGN, but that team's effect is 0 by construction, so it
    is emitted at the intercept rather than omitted; ``intercept`` is the league
    baseline used as the fallback strength for not-yet-seen teams in the
    walk-forward variant.

    Thin wrapper (T7.2): the pure ridge solve moved verbatim to
    :func:`sportsdataverse._common.ratings.dropped_level_ridge`; this name
    stays so existing internal imports (``cfb_ratings.py``,
    ``cfb_adjusted_epa`` call sites) keep working unchanged.
    """
    from sportsdataverse._common.ratings import dropped_level_ridge

    return dropped_level_ridge(clean, ridge_lambda)


def _fit_team_strengths(clean: pl.DataFrame, ridge_lambda: float) -> tuple[pl.DataFrame, pl.DataFrame, float]:
    """Offense/defense strengths shrunk toward the league average by each team's own sample.

    Every team gets its own offense and defense indicator (no reference level) and
    the same penalty ``ridge_lambda * _TEAM_SEASON_PLAYS`` in plays, so a team with
    ``n`` fit plays keeps about ``n / (n + penalty)`` of its signal and the
    intercept is the average team. Replaces :func:`_fit_opponent_ridge` for
    adjusted EPA, where the standardized fit shrank every team by the same ~3% and
    pinned the first team id (as a string) to the intercept on both sides.
    ``cfb_ratings`` still uses :func:`_fit_opponent_ridge`. Same return shape.
    """
    from sportsdataverse._common.ratings import opponent_adjusted_ridge

    if ridge_lambda <= 0:
        raise ValueError(f"ridge_lambda must be > 0, got {ridge_lambda}")
    if clean.height == 0:
        raise ValueError(
            f"cfb_adjusted_epa: no non-garbage-time plays to fit; is {_GARBAGE_MARGIN_COL} or period null?"
        )
    fit, intercept, _hfa = opponent_adjusted_ridge(
        clean.filter(pl.col("pos_team_id").is_not_null() & pl.col("def_pos_team_id").is_not_null()),
        off_col="pos_team_id",
        def_col="def_pos_team_id",
        home_col="home",
        resp_col="EPA",
        lam=ridge_lambda * _TEAM_SEASON_PLAYS,
        hfa_col="hfa",
    )
    offense = fit.select("team_id", adjmodelOff=pl.col("off_coef") + intercept)
    defense = fit.select("team_id", adjmodelDef=pl.col("def_coef") + intercept)
    return offense, defense, intercept


def _adjust_games(
    base: pl.DataFrame,
    offense: pl.DataFrame,
    defense: pl.DataFrame,
    *,
    fill_strength: float | None,
    defense_only: bool = True,
) -> pl.DataFrame:
    """Per-(game, pos_team) raw + opponent-adjusted EPA from given strength tables.

    ``fill_strength`` (the league baseline) replaces missing opponent strengths
    when set -- used by the walk-forward variant so not-yet-seen opponents shrink
    to average; the season variant passes ``None`` (reference-team opponents stay
    null and are excluded by the valid-games filter).

    A team-game exists when the team has plays on EITHER side. A team that defended
    plays in ``base`` but ran none of its own (an option offense with no pass plays
    in a pass-only frame) keeps that defensive game: offense columns null, the
    opponent's offense strength set, and ``adjmodelDef`` null, as ``adjmodelOff`` is
    for a game with offense plays only. ``defense_only=False`` drops those games, as
    ``method="pre598"`` always did (it reproduces the pre-#598 output exactly).
    """
    week = ["week"] if "week" in base.columns else []
    off_aggs = [pl.col("pos_team").last().alias("pos_team"), pl.col("EPA").mean().alias("raw_off_epa")]
    off_aggs += [pl.col(c).first() for c in week]
    off_game = (
        base.group_by(["game_id", "pos_team_id", "def_pos_team_id"])
        .agg(off_aggs)
        .join(defense, left_on="def_pos_team_id", right_on="team_id", how="left")
    )
    def_game = (
        base.group_by(["game_id", "def_pos_team_id", "pos_team_id"])
        .agg(pl.col("EPA").mean().alias("raw_def_epa"), *(pl.col(c).first() for c in week))
        .join(offense, left_on="pos_team_id", right_on="team_id", how="left")
    )
    opp = off_game.join(
        def_game.select("game_id", "def_pos_team_id", "raw_def_epa", "adjmodelOff"),
        left_on=["game_id", "pos_team_id"],
        right_on=["game_id", "def_pos_team_id"],
        how="left",
    )
    names = base.group_by("pos_team_id").agg(pl.col("pos_team").drop_nulls().last())
    def_only = (
        def_game.filter(pl.col("def_pos_team_id").is_not_null())
        .join(off_game, left_on=["game_id", "def_pos_team_id"], right_on=["game_id", "pos_team_id"], how="anti")
        .rename({"pos_team_id": "def_pos_team_id", "def_pos_team_id": "pos_team_id"})
        .join(names, on="pos_team_id", how="left")
    )
    if fill_strength is not None:
        opp = opp.with_columns(
            pl.col("adjmodelDef").fill_null(fill_strength),
            pl.col("adjmodelOff").fill_null(fill_strength),
        )
        def_only = def_only.with_columns(pl.col("adjmodelOff").fill_null(fill_strength))
    if defense_only:
        opp = pl.concat([opp, def_only], how="diagonal")
    return opp.with_columns(
        adj_off_epa=pl.col("raw_off_epa") - pl.col("adjmodelDef"),
        adj_def_epa=pl.col("raw_def_epa") - pl.col("adjmodelOff"),
    )


def _team_season(opp: pl.DataFrame) -> pl.DataFrame:
    """Per-team season figures from per-game rows: each side is the mean over the games where it is not null."""
    return (
        opp.group_by("pos_team_id")
        .agg(
            pos_team=pl.col("pos_team").drop_nulls().last(),
            valid_games=(pl.col("adj_off_epa").is_not_null() & pl.col("adj_def_epa").is_not_null()).sum(),
            adj_off_epa=pl.col("adj_off_epa").mean(),
            adj_def_epa=pl.col("adj_def_epa").mean(),
            off_strength_faced=pl.col("adjmodelOff").mean(),
            def_strength_faced=pl.col("adjmodelDef").mean(),
        )
        .filter(
            pl.col("adj_off_epa").is_not_null() & pl.col("adj_def_epa").is_not_null() & (pl.col("valid_games") >= 2)
        )
        .with_columns(net_adj_epa=pl.col("adj_off_epa") - pl.col("adj_def_epa"))
        .sort("pos_team_id")
    )


@overload
def cfb_adjusted_epa(
    plays: pl.DataFrame | pd.DataFrame,
    *,
    ridge_lambda: float | None = ...,
    method: Literal["current", "pre598"] = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...


@overload
def cfb_adjusted_epa(
    plays: pl.DataFrame | pd.DataFrame,
    *,
    ridge_lambda: float | None = ...,
    method: Literal["current", "pre598"] = ...,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


def cfb_adjusted_epa(
    plays: pl.DataFrame | pd.DataFrame,
    *,
    ridge_lambda: float | None = None,
    method: Literal["current", "pre598"] = "current",
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Season opponent-adjusted per-team EPA from a season's play-by-play.

    Fits one ridge of per-play ``EPA`` on offense-team, defense-team, and
    home-field indicators (every team shrunk toward the league average by its own
    play count) over the pass and rush plays that are not garbage time (the
    score-margin rule, see the module docstring), nets each team's per-game raw
    EPA on those same plays against the opponent's fitted strength, and averages
    to a season figure. In-sample/descriptive (the
    fit uses the whole season); for leak-free per-game values use
    :func:`cfb_adjusted_epa_by_game`.

    Args:
        plays: A cfbfastR-schema play-by-play frame (polars or pandas) with the
            columns listed in the module docstring. One season at a time.
        ridge_lambda: Ridge penalty. Under ``method="current"`` it is per play
            of a full team season: each team keeps
            ``n / (n + ridge_lambda * 577)`` of its own signal for its ``n``
            fit plays and is shrunk toward the league average by the rest
            (a fixed ~43 plays at the default, ~6% of a full season; most
            of it on a handful of plays); must be
            > 0. Under ``method="pre598"`` it is passed unscaled to the old
            standardized ridge (the per-observation penalty; no 577 scaling,
            no positivity check). ``None`` (default) means 0.075 for
            ``"current"`` (the owner's choice, ``_ADJ_EPA_LAMBDA``) and 0.035
            for ``"pre598"``.
        method: ``"current"`` (default) or ``"pre598"``, the fit this function
            used before #598 (``0.1 <= wp_before <= 0.9`` band, standardized
            ridge with the first team id as the reference level, lambda
            0.035, own EPA on every play). pre598 reads ``wp_before``
            instead of ``period`` / ``pos_score_diff_start``.
            It is kept only to reproduce older output; nfl-data's NFL team
            summaries now use ``"current"``, which beat it on NFL.
        return_as_pandas: Return a pandas ``DataFrame`` instead of polars.

    Returns:
        One row per team (>= 2 valid games): ``team_id``, ``pos_team``,
        ``valid_games``, ``adj_off_epa``, ``adj_def_epa``, ``off_strength_faced``,
        ``def_strength_faced``, ``net_adj_epa`` and their ``*_rank`` columns.

    Raises:
        KeyError: If ``plays`` is missing a required column.
        ValueError: If ``method`` is unknown, or (``"current"``) if
            ``ridge_lambda`` is not positive or every play is garbage time.

    Example:
        Quick start::

            import sportsdataverse.cfb as cfb
            pbp = cfb.load_cfb_pbp(seasons=[2023])
            cfb.cfb_adjusted_epa(pbp).sort("net_adj_epa_rank").head()

        Reproduce the pre-#598 fit (reads wp_before)::

            cfb.cfb_adjusted_epa(plays, method="pre598")

    See Also:
        * `cfbfastR`_ -- the R implementation this ports (``adjust_epa``).

    .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    """
    lam = _method_lambda(method, ridge_lambda)
    if method == "pre598":
        base, clean = _prepare(plays, _REQUIRED_COLUMNS)
        offense, defense, _ = _fit_opponent_ridge(clean, lam)
    else:
        base, clean = _prepare(plays, _ADJ_REQUIRED, None)
        offense, defense, _ = _fit_team_strengths(clean, lam)
        base = clean  # a team's own EPA on the same plays as the fit
    team = _team_season(_adjust_games(base, offense, defense, fill_strength=None, defense_only=method != "pre598"))
    out = team.with_columns(
        adj_off_epa_rank=_rank("adj_off_epa", descending=True),
        adj_def_epa_rank=_rank("adj_def_epa", descending=False),
        net_adj_epa_rank=_rank("net_adj_epa", descending=True),
    ).rename({"pos_team_id": "team_id"})
    return out.to_pandas() if return_as_pandas else out


def _walk_forward(
    base: pl.DataFrame,
    clean: pl.DataFrame,
    weeks: list,
    fit: Callable[..., tuple],
    lam: float,
    *,
    defense_only: bool = True,
) -> pl.DataFrame:
    """Adjust each week's ``base`` games with strengths fit on ``clean`` plays from earlier weeks only."""
    parts: list[pl.DataFrame] = []
    for week in weeks:
        prior = clean.filter(pl.col("_order") < week)
        if prior.height > 0 and prior["pos_team_id"].n_unique() >= 2 and prior["def_pos_team_id"].n_unique() >= 2:
            offense, defense, intercept = fit(prior, lam)
        else:
            offense, defense, intercept = _EMPTY_OFFENSE, _EMPTY_DEFENSE, None
        wk = base.filter(pl.col("_order") == week)
        parts.append(_adjust_games(wk, offense, defense, fill_strength=intercept, defense_only=defense_only))
    if parts:
        return pl.concat(parts, how="vertical_relaxed")
    return _adjust_games(base.head(0), _EMPTY_OFFENSE, _EMPTY_DEFENSE, fill_strength=None)


@overload
def cfb_adjusted_epa_by_game(
    plays: pl.DataFrame | pd.DataFrame,
    *,
    ridge_lambda: float | None = ...,
    method: Literal["current", "pre598"] = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...


@overload
def cfb_adjusted_epa_by_game(
    plays: pl.DataFrame | pd.DataFrame,
    *,
    ridge_lambda: float | None = ...,
    method: Literal["current", "pre598"] = ...,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


def cfb_adjusted_epa_by_game(
    plays: pl.DataFrame | pd.DataFrame,
    *,
    ridge_lambda: float | None = None,
    method: Literal["current", "pre598"] = "current",
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Walk-forward (point-in-time) opponent-adjusted EPA, one row per team-game.

    For each week ``w`` the opponent-strength ridge is fit on non-garbage-time
    plays from **weeks before ``w`` only**, then that week's games are adjusted with
    those as-of strengths -- so the value uses no future information and is valid
    as an in-season power-rating / model feature. Week 1 (no prior) yields null
    adjustments; not-yet-seen opponents fall back to the league baseline (an
    average team), and teams seen on few plays are shrunk most of the way there.

    Args:
        plays: A cfbfastR-schema play-by-play frame (polars or pandas) with the
            module-docstring columns **plus** ``week``. One season at a time.
        ridge_lambda: Ridge penalty, as in :func:`cfb_adjusted_epa` (``None``
            means 0.075 for ``"current"``, 0.035 for ``"pre598"``).
        method: ``"current"`` (default) or ``"pre598"``, the fit this function
            used before #598 (see :func:`cfb_adjusted_epa`). pre598 also keeps
            the old week order: it sorts by ``week`` alone and does not read
            ``seasonType``, so postseason games that restart at week 1 are fit
            with (and leak into) the regular season, exactly as before. It
            is kept only to reproduce older output; nfl-data's NFL team
            summaries now use ``"current"``, which beat it on NFL.
        return_as_pandas: Return a pandas ``DataFrame`` instead of polars.

    Returns:
        One row per (game, team), sorted by ``week`` then ``team_id``:
        ``game_id``, ``week``, ``team_id``, ``opponent_id``, ``pos_team``,
        ``raw_off_epa``, ``adj_off_epa``, ``raw_def_epa``, ``adj_def_epa``,
        ``off_strength_faced`` (opponent offense), ``def_strength_faced``
        (opponent defense), ``net_adj_epa``. The ``adj_*`` / ``net`` columns are
        null for week 1 (and any week with no prior fit). A team-game with plays
        on one side only (a pass-only frame and a team that threw no pass) keeps
        its row, with the other side's columns null; ``method="pre598"`` keeps
        its old rows, which drop a game the team defended but ran no play in.

    Raises:
        KeyError: If ``plays`` is missing a required column (incl. ``week``,
            and ``seasonType`` unless ``method="pre598"``).
        ValueError: If ``method`` is unknown, or (``"current"``) if
            ``ridge_lambda`` is not positive. (Every play garbage time gives an
            empty frame; a team-game with no non-garbage play has no row -- none
            of 38,620 in 2014-2026.)

    Example:
        Quick start::

            import sportsdataverse.cfb as cfb
            pbp = cfb.load_cfb_pbp(seasons=[2023])
            tg = cfb.cfb_adjusted_epa_by_game(pbp)
            tg.filter(pl.col("week") >= 5).sort("net_adj_epa", descending=True).head()

    See Also:
        * `cfbfastR`_ -- the season implementation this extends (``adjust_epa``).

    .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    """
    lam = _method_lambda(method, ridge_lambda)
    if method == "pre598":
        # The pre-#598 walk-forward, unchanged: no lambda check, weeks by `week` alone.
        base, clean = _prepare(plays, _BY_GAME_REQUIRED)
        fit, order = _fit_opponent_ridge, pl.col("week")
    else:
        if lam <= 0:  # week 1 has no prior fit, so the check in _fit_team_strengths may never run
            raise ValueError(f"ridge_lambda must be > 0, got {lam}")
        base, clean = _prepare(plays, _ADJ_BY_GAME_REQUIRED, None)
        base = clean  # each week's own EPA on the same plays the fits use
        # Bowls restart at week 1 with seasonType 3: order the postseason after every
        # regular-season week, or each week-w fit sees bowl games played months later.
        fit, order = _fit_team_strengths, pl.col("week") + pl.when(pl.col("seasonType") == 3).then(100).otherwise(0)
    base, clean = base.with_columns(_order=order), clean.with_columns(_order=order)
    weeks = sorted(base.filter(pl.col("_order").is_not_null())["_order"].unique().to_list())

    out = _walk_forward(base, clean, weeks, fit, lam, defense_only=method != "pre598")
    out = (
        out.with_columns(
            net_adj_epa=pl.col("adj_off_epa") - pl.col("adj_def_epa"),
            # a defense-only week has no offense row to name the team: take its name from its other weeks
            pos_team=pl.col("pos_team").fill_null(pl.col("pos_team").drop_nulls().last().over("pos_team_id")),
        )
        .rename(
            {
                "pos_team_id": "team_id",
                "def_pos_team_id": "opponent_id",
                "adjmodelDef": "def_strength_faced",
                "adjmodelOff": "off_strength_faced",
            }
        )
        .select(_BY_GAME_COLUMNS)
        .sort(["week", "team_id"])
    )
    return out.to_pandas() if return_as_pandas else out


# Per-game meta columns the ledger carries when the input has them (input name -> output name).
_LEDGER_META = {"season": "season", "week": "week", "seasonType": "season_type"}


def _cell_normal_equations(
    clean: pl.DataFrame,
) -> tuple[dict[str, int], int, np.ndarray, Callable[[np.ndarray], tuple[np.ndarray, np.ndarray]]]:
    """The fit plays as (game, offense, defense, site) cells -> (team index, team count, cell game ids, terms).

    Every regressor of :func:`_fit_team_strengths`' ridge is constant within a cell, so the
    play-level ``X'X`` / ``X'y`` are sums of one weighted outer product per cell; ``terms(rows)``
    returns that sum over the given cell rows. Columns: [off_0..off_{T-1}, def_0..def_{T-1}, intercept, home].
    """
    cells = (
        clean.filter(pl.col("pos_team_id").is_not_null() & pl.col("def_pos_team_id").is_not_null())
        .group_by(["game_id", "pos_team_id", "def_pos_team_id", "hfa"])
        .agg(n=pl.len().cast(pl.Float64), y=pl.col("EPA").sum())
    )
    teams = sorted(set(cells["pos_team_id"].to_list()) | set(cells["def_pos_team_id"].to_list()))
    idx = {t: i for i, t in enumerate(teams)}
    n_t = len(teams)
    p = 2 * n_t + 2
    n_w = cells["n"].to_numpy()
    y_w = cells["y"].to_numpy()  # sum of EPA in the cell = n * mean
    off_i = np.array([idx[t] for t in cells["pos_team_id"].to_list()], dtype=int)
    def_i = n_t + np.array([idx[t] for t in cells["def_pos_team_id"].to_list()], dtype=int)
    hfa = cells["hfa"].cast(pl.Float64).to_numpy()

    def terms(rows: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        a = np.zeros((p, p))
        b = np.zeros(p)
        for r in rows:
            x = np.zeros(p)
            x[[off_i[r], def_i[r], 2 * n_t]] = 1.0
            x[2 * n_t + 1] = hfa[r]
            a += n_w[r] * np.outer(x, x)
            b += y_w[r] * x
        return a, b

    return idx, n_t, cells["game_id"].to_numpy(), terms


def _untraced_teams(clean: pl.DataFrame) -> set[str]:
    """Teams with a fit play whose offense or defense id is null (that play's opponent is unknown)."""
    return set(
        clean.filter(pl.col("pos_team_id").is_null() | pl.col("def_pos_team_id").is_null())
        .select(pl.concat_list("pos_team_id", "def_pos_team_id").explode(empty_as_null=True).drop_nulls())
        .to_series()
        .to_list()
    )


def _leave_one_game_out(clean: pl.DataFrame, opp: pl.DataFrame, lam: float) -> pl.DataFrame:
    """Each team's season net adjusted EPA with one of its games removed, one row per (game, team).

    Removing game ``g`` refits the strengths without it and drops it from both teams' own
    averages, exactly as if ``g`` had never been played. Null when the team would keep fewer
    than two valid games (it would have no season value), and for every game of a team with a
    play whose offense or defense id is null: the per-game rows do not carry the opponent of
    such a play, so its refit cannot be reproduced and is not guessed.

    The fit is :func:`_fit_team_strengths`' ridge solved from its normal equations: every
    regressor is constant within a (game, offense, defense, site) cell, so the play-level
    ``X'X`` and ``X'y`` are sums of one weighted term per cell, and dropping a game subtracts
    that game's cells. One small solve per game, no frame operations inside the loop.
    """
    idx, n_t, cell_game, cell_terms = _cell_normal_equations(clean)
    p = 2 * n_t + 2
    a_all, b_all = cell_terms(np.arange(cell_game.size))
    penalty = np.full(p, lam * _TEAM_SEASON_PLAYS)
    penalty[2 * n_t] = 0.0  # free intercept
    penalty[2 * n_t + 1] = 0.0  # free home term

    # per team-game rows the season mean is taken over (`_adjust_games` output)
    rows_team = opp["pos_team_id"].to_numpy()
    rows_game = opp["game_id"].to_numpy()
    rows_opp = np.array([idx.get(t, -1) for t in opp["def_pos_team_id"].to_list()])
    raw_off = opp["raw_off_epa"].cast(pl.Float64).fill_null(np.nan).to_numpy()
    raw_def = opp["raw_def_epa"].cast(pl.Float64).fill_null(np.nan).to_numpy()
    untraced = _untraced_teams(clean)
    out_game: list[str] = []
    out_team: list[str] = []
    out_val: list[float | None] = []
    # a null game id (never seen in cfbfastR pbp) gets no refit: its rows keep a null influence
    for gid in opp.filter(pl.col("game_id").is_not_null())["game_id"].unique().sort().to_list():
        a_g, b_g = cell_terms(np.flatnonzero(cell_game == gid))
        a = a_all - a_g
        pen = penalty.copy()
        # no home/away contrast left (every remaining play neutral): fit the term at 0, as `opponent_adjusted_ridge`
        # does. Its `ptp == 0` test also fires on a constant nonzero column, which a real game frame cannot produce
        # (each non-neutral game has a +1 and a -1 side).
        if np.isclose(a[2 * n_t + 1, 2 * n_t + 1], 0.0):
            a[2 * n_t + 1, :] = 0.0
            a[:, 2 * n_t + 1] = 0.0
            pen[2 * n_t + 1] = 1.0
        beta = np.linalg.solve(a + np.diag(pen), b_all - b_g)
        off_str = beta[:n_t] + beta[2 * n_t]
        def_str = beta[n_t : 2 * n_t] + beta[2 * n_t]
        for team in np.unique(rows_team[rows_game == gid]):
            keep = (rows_team == team) & (rows_game != gid) & (rows_opp >= 0)
            adj_off = raw_off[keep] - def_str[rows_opp[keep]]
            adj_def = raw_def[keep] - off_str[rows_opp[keep]]
            valid = int((~np.isnan(adj_off) & ~np.isnan(adj_def)).sum())
            ok = valid >= 2 and (~np.isnan(adj_off)).any() and (~np.isnan(adj_def)).any()
            ok = ok and team not in untraced
            out_game.append(gid)
            out_team.append(team)
            out_val.append(float(np.nanmean(adj_off) - np.nanmean(adj_def)) if ok else None)
    return pl.DataFrame(
        {"game_id": out_game, "pos_team_id": out_team, "loo_net_adj_epa": out_val},
        schema={
            "game_id": pl.Utf8,
            "pos_team_id": pl.Utf8,
            "loo_net_adj_epa": pl.Float64,
        },
    )


# The ledger's value columns, after the id / carried meta columns (`_ledger_frame` names, after the renames).
_LEDGER_VALUE_COLUMNS = (
    "team_id",
    "pos_team",
    "opponent_id",
    "site",
    "off_plays",
    "def_plays",
    "raw_off_epa",
    "raw_def_epa",
    "raw_net_epa",
    "off_strength_faced",
    "def_strength_faced",
    "schedule_adj",
    "adj_off_epa",
    "adj_def_epa",
    "adj_net_epa",
    "off_weight",
    "def_weight",
    "raw_contribution",
    "schedule_contribution",
    "contribution",
    "net_adj_epa",
)


def _ledger_frame(clean: pl.DataFrame, opp: pl.DataFrame, season: pl.DataFrame) -> pl.DataFrame:
    """Per team-game ledger columns: site, plays in the fit, the schedule term, weights and contributions."""
    meta = [c for c in _LEDGER_META if c in clean.columns and c not in opp.columns]
    games = clean.group_by("game_id").agg(pl.col(c).first().alias(_LEDGER_META[c]) for c in meta)
    off_n = clean.group_by(["game_id", "pos_team_id"]).agg(off_plays=pl.len(), _hfa=pl.col("hfa").first())
    # the opponent's site, negated: the team's own site in a game where it ran no fit plays
    def_n = clean.group_by(["game_id", "def_pos_team_id"]).agg(def_plays=pl.len(), _def_hfa=-pl.col("hfa").first())
    n_off = pl.col("adj_off_epa").is_not_null().sum().over("pos_team_id")
    n_def = pl.col("adj_def_epa").is_not_null().sum().over("pos_team_id")
    hfa = pl.coalesce("_hfa", "_def_hfa")
    return (
        opp.join(off_n, on=["game_id", "pos_team_id"], how="left")
        .join(def_n, left_on=["game_id", "pos_team_id"], right_on=["game_id", "def_pos_team_id"], how="left")
        .join(season, on="pos_team_id", how="left")
        .join(games, on="game_id", how="left")
        .with_columns(
            site=pl.when(hfa == 1)
            .then(pl.lit("home"))
            .when(hfa == -1)
            .then(pl.lit("away"))
            .otherwise(pl.lit("neutral")),
            off_plays=pl.col("off_plays").fill_null(0),
            def_plays=pl.col("def_plays").fill_null(0),
            raw_net_epa=pl.col("raw_off_epa") - pl.col("raw_def_epa"),
            schedule_adj=pl.col("adjmodelOff") - pl.col("adjmodelDef"),
            adj_net_epa=pl.col("adj_off_epa") - pl.col("adj_def_epa"),
            off_weight=pl.when(pl.col("adj_off_epa").is_not_null()).then(1.0 / n_off),
            def_weight=pl.when(pl.col("adj_def_epa").is_not_null()).then(1.0 / n_def),
        )
        .with_columns(
            raw_contribution=(pl.col("off_weight") * pl.col("raw_off_epa")).fill_null(0.0)
            - (pl.col("def_weight") * pl.col("raw_def_epa")).fill_null(0.0),
            schedule_contribution=(pl.col("def_weight") * pl.col("adjmodelOff")).fill_null(0.0)
            - (pl.col("off_weight") * pl.col("adjmodelDef")).fill_null(0.0),
            contribution=(pl.col("off_weight") * pl.col("adj_off_epa")).fill_null(0.0)
            - (pl.col("def_weight") * pl.col("adj_def_epa")).fill_null(0.0),
        )
        .rename(
            {
                "pos_team_id": "team_id",
                "def_pos_team_id": "opponent_id",
                "adjmodelOff": "off_strength_faced",
                "adjmodelDef": "def_strength_faced",
            }
        )
    )


@overload
def cfb_adjusted_epa_ledger(
    plays: pl.DataFrame | pd.DataFrame,
    *,
    ridge_lambda: float | None = ...,
    influence: bool = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...


@overload
def cfb_adjusted_epa_ledger(
    plays: pl.DataFrame | pd.DataFrame,
    *,
    ridge_lambda: float | None = ...,
    influence: bool = ...,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


def cfb_adjusted_epa_ledger(
    plays: pl.DataFrame | pd.DataFrame,
    *,
    ridge_lambda: float | None = None,
    influence: bool = True,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Per-game decomposition of :func:`cfb_adjusted_epa`'s season figure, one row per team-game.

    The season ``net_adj_epa`` is a mean over games of ``adj_off_epa`` minus a mean over
    games of ``adj_def_epa``, and each game's adjusted value is its raw EPA plus a schedule
    term (the opponent's fitted strengths). This frame lays that sum out: per team-game the
    raw net EPA, the schedule term, the game's weight in each mean and its contribution. It
    uses the same plays, fit and penalty as :func:`cfb_adjusted_epa` (``method="current"``),
    so for every team ``contribution`` sums to its season ``net_adj_epa``, and
    ``raw_contribution + schedule_contribution == contribution`` row by row. The fitted
    home-field term is not netted out of a team's own EPA (nor is it in the season figure),
    so the ledger records each game's ``site`` and has no home term.

    With ``influence=True`` it also refits the season once per game without that game
    (leave one game out) and reports how far the game moved each of its two teams' season
    values (the refit moves every team; the ledger reports the two that played).

    Args:
        plays: A cfbfastR-schema play-by-play frame (polars or pandas) with the columns
            :func:`cfb_adjusted_epa` reads. One season at a time. ``season``, ``week`` and
            ``seasonType`` are carried through when present.
        ridge_lambda: Ridge penalty, as in :func:`cfb_adjusted_epa` (``None`` means 0.075).
        influence: Add ``loo_net_adj_epa`` and ``game_influence`` (one ridge refit per game;
            seconds for a full FBS season).
        return_as_pandas: Return a pandas ``DataFrame`` instead of polars.

    Returns:
        One row per (game, team) for the teams :func:`cfb_adjusted_epa` rates (two or more
        valid games), sorted by ``team_id``, then ``week`` (when present), then ``game_id``:
        ``game_id``, the carried ``season`` / ``week`` / ``season_type``, ``team_id``,
        ``pos_team``, ``opponent_id``, ``site`` (``home`` / ``away`` / ``neutral``),
        ``off_plays`` / ``def_plays`` (the team's offensive / defensive plays in the fit),
        ``raw_off_epa``, ``raw_def_epa``, ``raw_net_epa``, ``off_strength_faced`` /
        ``def_strength_faced`` (the opponent's fitted offense / defense, EPA/play),
        ``schedule_adj`` (``off_strength_faced - def_strength_faced``: what the schedule term
        adds to this game's raw net), ``adj_off_epa``, ``adj_def_epa``, ``adj_net_epa``,
        ``off_weight`` / ``def_weight`` (the game's weight in each season mean: 1 / the games
        where that side has fit plays, so the two differ when a game has plays on one side only),
        ``raw_contribution``, ``schedule_contribution``, ``contribution`` (to the season
        value), ``net_adj_epa`` (the season value, repeated) and, with ``influence``,
        ``loo_net_adj_epa`` (the season value without this game) and ``game_influence``
        (``net_adj_epa - loo_net_adj_epa``; both null when the team would keep fewer than
        two games).

    Raises:
        KeyError: If ``plays`` is missing a required column.
        ValueError: If ``ridge_lambda`` is not positive or every play is garbage time.

    Example:
        Quick start (``plays``: the team-summaries input; ``load_cfb_pbp`` alone lacks ``home``)::

            import polars as pl
            import sportsdataverse.cfb as cfb
            ledger = cfb.cfb_adjusted_epa_ledger(plays)
            ledger.filter(pl.col("pos_team") == "LSU").select("opponent_id", "raw_net_epa", "schedule_adj")

        The games that moved a team the most::

            ledger.sort(pl.col("game_influence").abs(), descending=True).head()

    See Also:
        * `cfbfastR`_ -- the R implementation of the season fit (``adjust_epa``).

    .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    """
    lam = _method_lambda("current", ridge_lambda)
    _, clean = _prepare(plays, _ADJ_REQUIRED, None)
    offense, defense, _ = _fit_team_strengths(clean, lam)
    opp = _adjust_games(clean, offense, defense, fill_strength=None)
    season = _team_season(opp).select("pos_team_id", "net_adj_epa")
    opp = opp.join(season.select("pos_team_id"), on="pos_team_id", how="semi")
    ledger = _ledger_frame(clean, opp, season)
    cols = ["game_id", *(n for n in _LEDGER_META.values() if n in ledger.columns), *_LEDGER_VALUE_COLUMNS]
    if influence:
        loo = _leave_one_game_out(clean, opp, lam).rename({"pos_team_id": "team_id"})
        ledger = ledger.join(loo, on=["game_id", "team_id"], how="left").with_columns(
            game_influence=pl.col("net_adj_epa") - pl.col("loo_net_adj_epa")
        )
        cols += ["loo_net_adj_epa", "game_influence"]
    out = ledger.select(cols).sort(["team_id", *(["week"] if "week" in cols else []), "game_id"])
    return out.to_pandas() if return_as_pandas else out
