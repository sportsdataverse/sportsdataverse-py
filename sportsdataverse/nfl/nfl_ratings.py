"""Native opponent-adjusted EPA power ratings for the NFL (model 1 of T4.2).

Fits an opponent-adjusted ridge on the **already-computed** ``epa`` column
from :func:`sportsdataverse.nfl.nfl_loaders.load_nfl_pbp` (owned by
``ep_wp.py`` -- this module never re-scores plays), producing per-team
offense / defense / special-teams components and ``adj_net``, plus
opponent-adjusted EPA per drive (``fei_*``, the CFB board's drive columns).

The solver, :func:`opponent_adjusted_ridge`, is re-exported from the
league-agnostic shared core :mod:`sportsdataverse._common.ratings` (T7.2) --
this module keeps its NFL-specific plumbing (loaders, competitive-play
filter, ``RatingsConfig``) and delegates the pure ridge math inward.

Non-market discipline (binding): nothing in this module reads
``spread_line`` / ``total_line`` / ``vegas_wp``; the competitive-play filter
uses the naive ``wp``.
"""

from __future__ import annotations

import dataclasses
import datetime
import warnings
from typing import Literal, overload

import pandas as pd
import polars as pl

from sportsdataverse._temporal import as_date

from sportsdataverse._common.ratings import opponent_adjusted_ridge
from sportsdataverse.nfl.nfl_loaders import load_nfl_pbp, load_nfl_schedule
from sportsdataverse.nfl.nfl_prediction_constants import (
    RatingsConfig,
    as_of_ratings_split,
    hfa_prior_weight,
    nfl_regular_season_weeks,
    season_hfa_prior,
)

__all__ = ["efficiency_ratings", "fei_ratings", "nfl_ratings", "opponent_adjusted_ridge", "special_teams_ratings"]


_EFFICIENCY_OUTPUT_SCHEMA: dict[str, pl.PolarsDataType] = {
    "team_id": pl.Utf8,
    "adj_off_epa": pl.Float64,
    "adj_def_epa": pl.Float64,
    "adj_net": pl.Float64,
    "games": pl.Int64,
}

_ST_OUTPUT_SCHEMA: dict[str, pl.PolarsDataType] = {
    "team_id": pl.Utf8,
    "adj_st_epa": pl.Float64,
}

_FEI_OUTPUT_SCHEMA: dict[str, pl.PolarsDataType] = {
    "team_id": pl.Utf8,
    "fei_off": pl.Float64,
    "fei_def": pl.Float64,
    "fei_net": pl.Float64,
}


def _home_prior_kwargs(home: pl.Series, games: int, prior: float | None, cfg: RatingsConfig) -> dict[str, float]:
    """Ridge kwargs that pull the home term toward ``prior`` with the weight of ``cfg.hfa_prior_games`` games.

    The penalty is that many games' worth of the home regressor's centered sum of squares
    (its information about the home term, net of the intercept), so a fit on ``n`` games
    keeps about ``n / (n + hfa_prior_games)`` of its own estimate. Empty (exactly the free fit)
    when ``prior`` is None or the weight is 0.
    """
    if prior is None or games == 0 or cfg.hfa_prior_games == 0:
        return {}
    x = home.cast(pl.Float64)
    info = float(((x - x.mean()) ** 2).sum())
    return {"home_prior": prior, "penalize_home": cfg.hfa_prior_games * info / games}


def efficiency_ratings(
    plays: pl.DataFrame, *, config: RatingsConfig | None = None, hfa_prior: float | None = None
) -> pl.DataFrame:
    """One row per team: opponent-adjusted offense/defense EPA per play.

    Filters ``plays`` to competitive non-special-teams scrimmage plays
    (``special != 1``, ``qb_kneel != 1``, ``qb_spike != 1``,
    ``min_competitive_wp <= wp <= max_competitive_wp``, non-null
    ``epa``/``posteam``/``defteam``) and fits
    :func:`opponent_adjusted_ridge` on ``epa``. Callers pass an already
    as-of-date-filtered frame (the public ``nfl_ratings`` entry point does
    the date filter) -- this function is pure.

    Args:
        plays: An ``load_nfl_pbp``-schema frame carrying ``game_id``,
            ``posteam``, ``defteam``, ``home_team``, ``epa``, ``wp``,
            ``special``, ``qb_kneel``, ``qb_spike``.
        config: Tuning knobs (``ridge_lambda`` + the competitive-``wp``
            window, and ``hfa_prior_games`` when ``hfa_prior`` is given);
            defaults to :class:`RatingsConfig`.
        hfa_prior: Home-offense EPA per play to shrink the home term toward
            (``nfl_ratings`` passes :func:`~sportsdataverse.nfl.nfl_prediction_constants.season_hfa_prior`) with the
            weight of ``config.hfa_prior_games`` games as given (``nfl_ratings`` tapers it first, see
            :func:`tapered_ratings_config`); None (default) fits it freely.

    Returns:
        pl.DataFrame: One row per ``team_id`` (Utf8) with ``adj_off_epa`` /
        ``adj_def_epa`` / ``adj_net`` (Float64, ``adj_net = adj_off_epa -
        adj_def_epa``) and ``games`` (Int64). Zero-row, correctly-typed on
        empty/fully-filtered input.

    Example:
        Quick start::

            from sportsdataverse.nfl.nfl_ratings import efficiency_ratings
            ratings = efficiency_ratings(pbp)
            ratings.sort("adj_net", descending=True).head()
    """
    return _efficiency_fit(plays, config or RatingsConfig(), hfa_prior)[0]


def tapered_ratings_config(
    cfg: RatingsConfig, plays: pl.DataFrame, schedule: pl.DataFrame | None = None
) -> RatingsConfig:
    """``cfg`` with ``hfa_prior_games`` tapered to how far into its season ``plays`` reach.

    :func:`nfl_ratings` and the QB layer fit through this; :func:`efficiency_ratings` and
    :func:`fei_ratings` apply ``config.hfa_prior_games`` as given.

    Args:
        cfg: The configuration whose ``hfa_prior_games`` / ``hfa_prior_taper`` set the schedule.
        plays: The plays the fit will see, with ``season``, ``week`` and ``game_id`` (and
            ``gameday`` when ``schedule`` is given). Only the latest season counts. A playoff game
            (``week`` past the regular season, as nflverse numbers them) means the whole regular
            season is in and the prior carries no weight.
        schedule: Optional schedule with ``game_id``, ``season``, ``week`` and ``gameday`` (a
            date). Its regular-season games on or before the last day ``plays`` reach count as
            played even when the play-by-play lacks them (2000 lacks two); the count is the larger
            of the two, so a schedule holding only some games cannot lower it.

    Returns:
        ``cfg`` with ``hfa_prior_games`` replaced by
        :func:`~sportsdataverse.nfl.nfl_prediction_constants.hfa_prior_weight`; empty ``plays``
        keep ``cfg``.
    """
    if plays.height == 0:
        return cfg
    season = int(plays["season"].max())
    weeks = nfl_regular_season_weeks(season)
    this = plays.filter(pl.col("season") == season)
    if (this["week"] > weeks).any():
        return dataclasses.replace(cfg, hfa_prior_games=0.0)
    played = this.filter(pl.col("week") <= weeks)["game_id"].n_unique()
    if schedule is not None:
        last = this["gameday"].max()
        listed = schedule.filter(
            (pl.col("season") == season) & (pl.col("week") <= weeks) & (pl.col("gameday") <= last)
        )["game_id"].n_unique()
        played = max(played, listed)
    return dataclasses.replace(cfg, hfa_prior_games=hfa_prior_weight(season, played, cfg))


def _efficiency_fit(plays: pl.DataFrame, cfg: RatingsConfig, hfa_prior: float | None) -> tuple[pl.DataFrame, float]:
    """:func:`efficiency_ratings` and the fitted home-offense term (0.0 on empty input)."""
    clean = plays.filter(
        (pl.col("epa").is_not_null())
        & (pl.col("posteam").is_not_null())
        & (pl.col("defteam").is_not_null())
        & (pl.col("home_team").is_not_null())
        & (pl.col("special") != 1)
        & (pl.col("qb_kneel") != 1)
        & (pl.col("qb_spike") != 1)
        & (pl.col("wp") >= cfg.min_competitive_wp)
        & (pl.col("wp") <= cfg.max_competitive_wp)
    )
    if clean.height == 0:
        return pl.DataFrame(schema=_EFFICIENCY_OUTPUT_SCHEMA), 0.0

    frame, _intercept, home = opponent_adjusted_ridge(
        clean,
        off_col="posteam",
        def_col="defteam",
        home_col="home_team",
        resp_col="epa",
        lam=cfg.ridge_lambda,
        **_home_prior_kwargs(
            clean["posteam"].cast(pl.Utf8) == clean["home_team"].cast(pl.Utf8),
            clean["game_id"].n_unique(),
            hfa_prior,
            cfg,
        ),
    )
    games = clean.group_by(pl.col("posteam").cast(pl.Utf8).alias("team_id")).agg(
        pl.col("game_id").n_unique().cast(pl.Int64).alias("games")
    )
    assert frame.schema["team_id"] == games.schema["team_id"]
    out = (
        frame.join(games, on="team_id", how="left")
        .with_columns(pl.col("games").fill_null(0))
        .rename({"off_coef": "adj_off_epa", "def_coef": "adj_def_epa"})
        .with_columns(adj_net=pl.col("adj_off_epa") - pl.col("adj_def_epa"))
        .select("team_id", "adj_off_epa", "adj_def_epa", "adj_net", "games")
    )
    return out, home


def special_teams_ratings(plays: pl.DataFrame, *, config: RatingsConfig | None = None) -> pl.DataFrame:
    """One row per team: opponent-adjusted special-teams EPA per play.

    Reuses :func:`opponent_adjusted_ridge` (no forked solver) restricted to
    ``special == 1`` plays with ``resp_col="epa"``; ``adj_st_epa`` is the
    ``off_coef`` (the special-teams unit acting as "offense" on the play).
    Teams appearing anywhere in ``plays`` but on no special-teams play get
    the documented neutral fill ``adj_st_epa = 0.0``.

    Args:
        plays: An ``load_nfl_pbp``-schema frame carrying ``posteam``,
            ``defteam``, ``home_team``, ``epa``, ``special``. Not
            pre-filtered -- this function selects the ST plays itself.
        config: Tuning knobs (only ``ridge_lambda`` is consulted); defaults
            to :class:`RatingsConfig`.

    Returns:
        pl.DataFrame: One row per ``team_id`` (Utf8) with ``adj_st_epa``
        (Float64). Zero-row, correctly-typed when ``plays`` is empty.

    Example:
        Quick start::

            from sportsdataverse.nfl.nfl_ratings import special_teams_ratings
            st = special_teams_ratings(pbp)
            st.sort("adj_st_epa", descending=True).head()
    """
    cfg = config or RatingsConfig()
    if plays.height == 0:
        return pl.DataFrame(schema=_ST_OUTPUT_SCHEMA)
    roster = plays.select(pl.col("posteam").cast(pl.Utf8).alias("team_id")).drop_nulls().unique()
    st_plays = plays.filter(
        (pl.col("special") == 1)
        & (pl.col("epa").is_not_null())
        & (pl.col("posteam").is_not_null())
        & (pl.col("defteam").is_not_null())
    )
    if st_plays.height == 0:
        return roster.with_columns(pl.lit(0.0).alias("adj_st_epa")).select("team_id", "adj_st_epa")
    frame, _intercept, _home = opponent_adjusted_ridge(
        st_plays,
        off_col="posteam",
        def_col="defteam",
        home_col="home_team",
        resp_col="epa",
        lam=cfg.ridge_lambda,
    )
    assert roster.schema["team_id"] == frame.schema["team_id"]
    return (
        roster.join(frame.select("team_id", "off_coef"), on="team_id", how="left")
        .with_columns(pl.col("off_coef").fill_null(0.0).alias("adj_st_epa"))
        .select("team_id", "adj_st_epa")
    )


def _drive_totals(plays: pl.DataFrame) -> pl.DataFrame:
    """Summed ``epa`` per ``(game_id, fixed_drive, posteam)`` drive, with its home-field code.

    The drive definition :func:`fei_ratings` documents: kickoffs, punts and
    kneel-downs out, fragments with no scrimmage snap dropped.
    """
    clean = plays.filter(
        pl.col("epa").is_not_null()
        & pl.col("posteam").is_not_null()
        & pl.col("defteam").is_not_null()
        & pl.col("fixed_drive").is_not_null()
        & (pl.col("qb_kneel").fill_null(0) != 1)
        & pl.col("play_type").is_in(["kickoff", "punt"]).fill_null(False).not_()
    )
    hfa = (
        pl.when(pl.col("location") == "Neutral")
        .then(pl.lit(0))
        .when(pl.col("posteam") == pl.col("home_team"))
        .then(pl.lit(1))
        .otherwise(pl.lit(-1))
    )
    return (
        clean.with_columns(hfa=hfa)
        .group_by("game_id", "fixed_drive", "posteam", maintain_order=True)
        .agg(
            pl.col("defteam").first(),
            pl.col("home_team").first(),
            pl.col("hfa").first(),
            pl.col("epa").sum(),
            snap=pl.col("play_type").is_in(["pass", "run", "field_goal", "qb_spike"]).any(),
        )
        .filter("snap")
    )


def fei_ratings(
    plays: pl.DataFrame, *, config: RatingsConfig | None = None, hfa_prior: float | None = None
) -> pl.DataFrame:
    """One row per team: opponent-adjusted EPA per drive (the NFL twin of the CFB ``fei_*``).

    Drive value is the summed ``epa`` of a possession's plays less kickoffs,
    punts and kneel-downs: from the EP of its first snap to the EP before the
    punt, or through the field goal, extra point, score or turnover that ended
    it. Returns and coverage stay in ``adj_st_epa``; field goals and extra
    points count in both, here as drive outcomes. A fragment with no scrimmage
    snap (an extra point alone after a return touchdown) is not a drive. There
    is no win-probability window (the CFB ``fei_*`` keep garbage time too).
    Plays are grouped by ``(game_id, fixed_drive, posteam)``: nflfastR's
    ``fixed_drive`` sometimes carries two possession teams (a return
    turnover), and each team keeps its own plays. The drive totals are fit
    through :func:`opponent_adjusted_ridge`, the solver the other NFL
    components use, with a ``+1`` home / ``0`` neutral / ``-1`` road
    home-field term (a null ``location`` counts as a home game).

    Each team carries its own offense and defense indicator beside a free
    intercept, so each side's coefficients sum to zero and the levels are
    absolute: ``fei_off`` is the EPA a team's offense adds per drive against an
    average defense on a neutral field, and the league average is the fitted
    intercept (about -0.05 EPA per drive in 2023), not 0. The CFB
    :func:`sportsdataverse.cfb.cfb_ratings.fei_ratings` instead reports
    levels relative to the average team, which sits at 0.

    Args:
        plays: A ``load_nfl_pbp``-schema frame carrying ``game_id``,
            ``fixed_drive``, ``posteam``, ``defteam``, ``home_team``,
            ``location``, ``play_type``, ``epa``, ``qb_kneel``. Not
            pre-aggregated to drives.
        config: Tuning knobs; ``fei_ridge_lambda`` (a penalty in drives: a
            full season's ~190 drives a team keeps about
            ``190 / (190 + fei_ridge_lambda)`` of its signal, a week-3 vintage
            about a third) and, when ``hfa_prior`` is given,
            ``hfa_prior_games``. Defaults to :class:`RatingsConfig`.
        hfa_prior: Home-field EPA per drive to shrink the home term toward
            (``nfl_ratings`` passes :func:`~sportsdataverse.nfl.nfl_prediction_constants.season_hfa_prior`) with the
            weight of ``config.hfa_prior_games`` games as given (``nfl_ratings`` tapers it first, see
            :func:`tapered_ratings_config`); None (default) fits it freely.

    Returns:
        pl.DataFrame: One row per ``team_id`` (Utf8) with ``fei_off`` (EPA per
        drive the offense adds, higher is better), ``fei_def`` (EPA per drive
        allowed, lower is better) and ``fei_net`` (``fei_off - fei_def``), all
        Float64. Zero-row, correctly-typed on empty/fully-filtered input.

    Raises:
        polars.exceptions.ColumnNotFoundError: If ``plays`` lacks one of the
            columns listed under ``plays``.

    Example:
        Quick start::

            from sportsdataverse.nfl.nfl_ratings import fei_ratings
            fei = fei_ratings(pbp)
            fei.sort("fei_net", descending=True).head()

    See Also:
        * `nflfastR`_ -- the R package whose EPA model and ``fixed_drive`` feed
          these ratings.

    .. _nflfastR: https://www.nflfastr.com
    """
    return _fei_fit(plays, config or RatingsConfig(), hfa_prior)[0]


def _fei_fit(plays: pl.DataFrame, cfg: RatingsConfig, hfa_prior: float | None) -> tuple[pl.DataFrame, float]:
    """:func:`fei_ratings` and the fitted home-field term (0.0 on empty input)."""
    drives = _drive_totals(plays)
    if drives.height == 0:
        return pl.DataFrame(schema=_FEI_OUTPUT_SCHEMA), 0.0
    frame, intercept, home = opponent_adjusted_ridge(
        drives,
        off_col="posteam",
        def_col="defteam",
        home_col="home_team",
        resp_col="epa",
        lam=cfg.fei_ridge_lambda,
        hfa_col="hfa",
        **_home_prior_kwargs(drives["hfa"], drives["game_id"].n_unique(), hfa_prior, cfg),
    )
    out = frame.select(
        "team_id",
        fei_off=pl.col("off_coef") + intercept,
        fei_def=pl.col("def_coef") + intercept,
        fei_net=pl.col("off_coef") - pl.col("def_coef"),
    )
    return out, home


def _add_fei(ratings: pl.DataFrame, fei: pl.DataFrame) -> pl.DataFrame:
    """Join the drive ratings onto the per-play ratings and dense-rank them.

    ``fei_off_rank`` / ``fei_net_rank`` descend; ``fei_def_rank`` ascends
    (fewer EPA allowed per drive ranks better), as in ``cfb_ratings``. Warns
    when the per-play fit has teams but the drive fit has none (``fixed_drive``
    all null, or no drive with a scrimmage snap): ``fei_*`` are then all null.
    """
    assert ratings.schema["team_id"] == fei.schema["team_id"]
    if ratings.height > 0 and fei.height == 0:
        warnings.warn(
            "nfl_ratings: no drive survives (fixed_drive all null or no scrimmage snaps), so fei_* are null",
            stacklevel=4,
        )
    return ratings.join(fei, on="team_id", how="left").with_columns(
        fei_off_rank=pl.col("fei_off").rank(method="dense", descending=True).cast(pl.Int64),
        fei_def_rank=pl.col("fei_def").rank(method="dense", descending=False).cast(pl.Int64),
        fei_net_rank=pl.col("fei_net").rank(method="dense", descending=True).cast(pl.Int64),
    )


def _add_ranks(df: pl.DataFrame) -> pl.DataFrame:
    """Append dense ranks + a net z-score to a ratings frame.

    Adds ``off_rank`` (dense on ``adj_off_epa`` descending), ``def_rank``
    (dense on ``adj_def_epa`` **ascending** -- lower allowed EPA is better),
    ``net_rank`` (dense on ``adj_net`` descending), and ``net_z`` (z-score of
    ``adj_net``; 0.0 when the standard deviation is zero). Pure frame->frame.
    """
    out = df.with_columns(
        off_rank=pl.col("adj_off_epa").rank(method="dense", descending=True).cast(pl.Int64),
        def_rank=pl.col("adj_def_epa").rank(method="dense", descending=False).cast(pl.Int64),
        net_rank=pl.col("adj_net").rank(method="dense", descending=True).cast(pl.Int64),
    )
    std_val = out["adj_net"].std()
    if not std_val:
        return out.with_columns(net_z=pl.lit(0.0).cast(pl.Float64))
    mean_net = float(out["adj_net"].mean() or 0.0)
    return out.with_columns(net_z=(pl.col("adj_net") - mean_net) / float(std_val))


# Down-select applied to the loaded pbp BEFORE the ridge so no market column
# (spread_line / total_line / vegas_wp) can leak into the rating fit -- the
# binding non-market boundary of this spine.
_RIDGE_INPUT_COLUMNS: tuple[str, ...] = (
    "game_id",
    "posteam",
    "defteam",
    "home_team",
    "epa",
    "wp",
    "special",
    "qb_kneel",
    "qb_spike",
    "play_type",
    "fixed_drive",
    "location",
)

# The drive columns follow the per-play ones. nfl-data's weekly vintages append
# `as_of_week` after all of these, so it moves from position 11 to 17 there.
_RATINGS_OUTPUT_SCHEMA: dict[str, pl.PolarsDataType] = {
    "season": pl.Int64,
    "team_id": pl.Utf8,
    "adj_off_epa": pl.Float64,
    "adj_def_epa": pl.Float64,
    "adj_st_epa": pl.Float64,
    "adj_net": pl.Float64,
    "games": pl.Int64,
    "off_rank": pl.Int64,
    "def_rank": pl.Int64,
    "net_rank": pl.Int64,
    "net_z": pl.Float64,
    "fei_off": pl.Float64,
    "fei_def": pl.Float64,
    "fei_net": pl.Float64,
    "fei_off_rank": pl.Int64,
    "fei_def_rank": pl.Int64,
    "fei_net_rank": pl.Int64,
}


@overload
def nfl_ratings(
    seasons: int | list[int],
    *,
    as_of_date: datetime.date | None = ...,
    config: RatingsConfig | None = ...,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...
@overload
def nfl_ratings(
    seasons: int | list[int],
    *,
    as_of_date: datetime.date | None = ...,
    config: RatingsConfig | None = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...
def nfl_ratings(
    seasons: int | list[int],
    *,
    as_of_date: datetime.date | None = None,
    config: RatingsConfig | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """One row per team: the native NFL ratings spine (off/def/ST EPA + EPA per drive).

    Public orchestrator over :func:`efficiency_ratings`,
    :func:`special_teams_ratings` and :func:`fei_ratings`. Loads play-by-play + schedule via
    ``load_nfl_pbp`` / ``load_nfl_schedule``, joins each game's ``gameday``
    onto the plays, optionally applies the as-of-date leakage boundary
    (only plays from games with ``gameday < as_of_date`` are used), then
    fits the three components and reshapes into one wide per-team table with
    dense ranks and a net z-score.

    The per-play and drive fits shrink their home-field term toward the
    season's prior (:func:`~sportsdataverse.nfl.nfl_prediction_constants.season_hfa_prior`: the games-weighted mean of the
    last ``hfa_prior_seasons`` full-season fits before it) with the weight of
    ``hfa_prior_games`` games tapered to exactly 0 once the regular season is
    played (:func:`~sportsdataverse.nfl.nfl_prediction_constants.hfa_prior_weight`,
    read from the latest season and week in the plays), so a vintage built on a
    week or two of games does not take its home edge from those games alone,
    and a season's final ratings are the free fit. Early-season vintages move;
    final ratings don't. 1999, with no earlier season, fits it freely.

    The loaded pbp is down-selected to the ridge columns *before* any fit so
    no market column (``spread_line`` / ``vegas_wp``) can leak into the
    ratings (the binding non-market boundary).

    Args:
        seasons: A single season (e.g. ``2023``) or a list of seasons pooled
            into one combined fit. A pooled fit shrinks toward its earliest season's prior
            with the weight its latest season's games played leave, so early in that season
            the home term stays near the prior whatever the earlier seasons held.
        as_of_date: When given, only plays from games strictly before this
            date are used (mirrors what was knowable heading into that date).
            ``None`` (default) uses the full season(s).
        config: Tuning knobs forwarded to every component fit; defaults to
            :class:`RatingsConfig`.
        return_as_pandas: If True, returns a pandas DataFrame.

    Returns:
        A DataFrame with one row per ``team_id``: ``season`` (Int64 -- the
        single passed season, ``null`` for a pooled multi-season call),
        ``team_id`` (Utf8), ``adj_off_epa`` / ``adj_def_epa`` / ``adj_st_epa``
        / ``adj_net`` (Float64; ``adj_net`` is offense minus defense --
        special teams stays a separate column), ``games`` (Int64),
        ``off_rank`` / ``def_rank`` / ``net_rank`` (Int64; ``def_rank``
        ascends -- fewer EPA allowed ranks better), ``net_z`` (Float64),
        ``fei_off`` / ``fei_def`` / ``fei_net`` (Float64, opponent-adjusted
        EPA per drive from :func:`fei_ratings`) and ``fei_off_rank`` /
        ``fei_def_rank`` / ``fei_net_rank`` (Int64; ``fei_def_rank`` ascends).
        Zero-row, correctly-typed when the seasons have no data or
        ``as_of_date`` filters out every play.

    Example:
        Quick start::

            from sportsdataverse.nfl import nfl_ratings
            ratings = nfl_ratings(2023)
            ratings.sort("net_rank").head()

        As-of-date leakage boundary::

            import datetime as dt
            week6 = nfl_ratings(2023, as_of_date=dt.date(2023, 10, 12))

    See Also:
        * `nflfastR`_ -- the R package whose EPA model feeds these ratings.

    .. _nflfastR: https://www.nflfastr.com
    """
    cfg = config or RatingsConfig()
    season_list: list[int] = [seasons] if isinstance(seasons, int) else list(seasons)

    plays = load_nfl_pbp(season_list)
    schedule = load_nfl_schedule(season_list)
    if plays.is_empty() or schedule.is_empty():
        empty = pl.DataFrame(schema=_RATINGS_OUTPUT_SCHEMA)
        return empty.to_pandas() if return_as_pandas else empty

    plays = plays.select(*_RIDGE_INPUT_COLUMNS, "season", "week").with_columns(pl.col("game_id").cast(pl.Utf8))
    schedule = schedule.with_columns(pl.col("game_id").cast(pl.Utf8))
    assert plays.schema["game_id"] == schedule.schema["game_id"]

    schedule = schedule.with_columns(as_date(pl.col("gameday")).alias("gameday"))
    dated = plays.join(schedule.select("game_id", "gameday"), on="game_id", how="left")
    if as_of_date is not None:
        dated = as_of_ratings_split(dated, as_of_date)

    # A pooled call shrinks toward its earliest season's prior, which no season in it has seen, with
    # the weight its latest season's progress leaves (0 once that regular season is complete).
    prior = season_hfa_prior(min(season_list), cfg) or (None, None)
    fit_cfg = tapered_ratings_config(cfg, dated, schedule.select("game_id", "season", "week", "gameday"))
    eff = efficiency_ratings(dated, config=fit_cfg, hfa_prior=prior[0])
    if eff.height == 0:
        empty = pl.DataFrame(schema=_RATINGS_OUTPUT_SCHEMA)
        return empty.to_pandas() if return_as_pandas else empty
    st = special_teams_ratings(dated, config=cfg)
    assert eff.schema["team_id"] == st.schema["team_id"]

    season_value: int | None = season_list[0] if len(season_list) == 1 else None
    out = (
        eff.join(st, on="team_id", how="left")
        .with_columns(
            pl.col("adj_st_epa").fill_null(0.0),
            pl.lit(season_value).cast(pl.Int64).alias("season"),
        )
        .pipe(_add_ranks)
        .pipe(_add_fei, fei_ratings(dated, config=fit_cfg, hfa_prior=prior[1]))
        .select(*_RATINGS_OUTPUT_SCHEMA.keys())
    )
    return out.to_pandas() if return_as_pandas else out
