"""Three optional inputs of the joint impact rating, NBA only and off by default.

:func:`~sportsdataverse.nba.nba_joint_impact.joint_impact_season` reads points and a box prior. They can be made a
little less noisy from data the public releases already hold:

* :func:`three_point_luck` says how many points of each possession came from its threes going in more or less often than
  these shooters usually make them. The rating takes a fitted share of that out
  (``luck_share`` of :data:`~sportsdataverse.nba.nba_joint_impact.JOINT_IMPACT_OPTIONAL_PARAMS`).
* :func:`free_throw_luck` does the same for free throws (``free_throw_share`` of
  :data:`~sportsdataverse.nba.nba_joint_impact.JOINT_IMPACT_FULL_PARAMS`).
* :func:`tracking_box_prior` corrects the defensive box prior with hustle and tracking stats the box score lacks.

Neither is read by a published file. How each did on next season's games, and the tests still to come, are in
``tools/models/joint_impact/fit.py``.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping

import numpy as np
import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas

#: League-average threes added to each shooter's own before reading the rate. A priori.
LUCK_PAD: float = 250.0

#: League-average free throws added to each shooter's own. Players' true rates differ by about ten points, so a shooter's
#: own 20 to 25 say as much as the league's average does. A priori.
FREE_THROW_PAD: float = 25.0

#: Weight of a shooter's threes, or free throws, a season older. A priori.
LUCK_DECAY: float = 0.6

#: Earlier seasons read for a shooter's rate.
LUCK_SEASONS: int = 3

#: First season of the hustle stats (ending year).
HUSTLE_FIRST_SEASON: int = 2016

#: Seasons the correction must have to learn from, so 2018-19 is the first one corrected.
TRACKING_MIN_SEASONS: int = 3

#: League-average minutes added to each player's own before reading a rate. A priori.
TRACKING_PAD_MINUTES: float = 400.0

#: Minutes a player-season needs to be learned from. A priori.
TRACKING_MIN_MINUTES: float = 200.0

#: Groups of players: a player's correction is learned from the other groups, so never from his own career.
TRACKING_FOLDS: int = 5

#: Ridge penalties tried; the one that misses least on players held out in turn is used.
TRACKING_PENALTIES: tuple[float, ...] = (30.0, 100.0, 300.0, 1e3, 3e3, 1e4, 1e5)

#: Columns read from ``nba_tracking_value``, all season totals.
TRACKING_FEATURES: tuple[str, ...] = ("rim_protect_pts_saved", "d_fga", "reb_chances", "oreb_oe", "dreb_oe")

#: Columns read from ``nba_stats_hustle``, all season totals. Box outs start in 2017-18.
HUSTLE_FEATURES: tuple[str, ...] = (
    "contested_shots_2_pt",
    "contested_shots_3_pt",
    "deflections",
    "charges_drawn",
    "screen_assists",
    "off_loose_balls_recovered",
    "def_loose_balls_recovered",
    "off_boxouts",
    "def_boxouts",
)

_POSSESSION = ("game_id", "period", "possession_number")


def _threes(plays: pl.DataFrame) -> pl.DataFrame:
    """One row per regular-season three: its possession, the shooter and whether it went in."""
    return plays.filter(
        (pl.col("is_field_goal").cast(pl.Boolean) == True)
        & (pl.col("shot_value") == 3)
        & (pl.col("game_id").cast(pl.Utf8).str.zfill(10).str.slice(2, 1) == "2")
    ).select(
        pl.col("game_id").cast(pl.Utf8).str.zfill(10),
        pl.col("period", "possession_number", "person_id").cast(pl.Int64),
        made=pl.col("is_made_shot").cast(pl.Boolean).fill_null(False).cast(pl.Float64),
    )


def _free_throws(plays: pl.DataFrame) -> pl.DataFrame:
    """One row per regular-season free throw. Only the description says whether it went in."""
    return plays.filter(
        pl.col("action_type").str.to_lowercase().str.contains("free throw", literal=True)
        & (pl.col("game_id").cast(pl.Utf8).str.zfill(10).str.slice(2, 1) == "2")
    ).select(
        pl.col("game_id").cast(pl.Utf8).str.zfill(10),
        pl.col("period", "possession_number", "person_id").cast(pl.Int64),
        made=(pl.col("description").str.starts_with("MISS") == False).cast(pl.Float64),
    )


def _with_luck(
    possessions: pl.DataFrame,
    plays: Mapping[int, pl.DataFrame],
    season: int,
    *,
    column: str,
    shots: Callable[[pl.DataFrame], pl.DataFrame],
    what: str,
    value: float,
    pad: float,
) -> pl.DataFrame:
    """``possessions`` with the points its shots of one kind brought in above their shooters' usual rates."""
    if season not in plays:
        raise ValueError(f"plays has no season {season}")
    taken = {y: shots(plays[y]) for y in range(season - LUCK_SEASONS, season + 1) if y in plays}
    own = taken[season]
    if own.is_empty():
        raise ValueError(f"plays has no regular-season {what} in {season}")
    league = float(own["made"].to_numpy().mean())
    usual = (
        pl.concat([t.with_columns(w=pl.lit(LUCK_DECAY ** (season - y))) for y, t in taken.items()])
        .group_by("person_id")
        .agg(made=(pl.col("made") * pl.col("w")).sum(), taken=pl.col("w").sum())
        .select("person_id", usual=(pl.col("made") + pad * league) / (pl.col("taken") + pad))
    )
    luck = (
        own.join(usual, on="person_id", how="left")
        .group_by(_POSSESSION)
        .agg(**{column: value * (pl.col("made") - pl.col("usual").fill_null(league)).sum()})
    )
    keys = [
        pl.col("game_id").cast(pl.Utf8).str.zfill(10).alias("_game_id"),
        pl.col("period").cast(pl.Int64).alias("_period"),
        pl.col("possession_number").cast(pl.Int64).alias("_possession_number"),
    ]
    return (
        possessions.drop(column, strict=False)
        .with_columns(keys)
        .join(
            luck.rename({c: f"_{c}" for c in _POSSESSION}),
            on=[f"_{c}" for c in _POSSESSION],
            how="left",
            maintain_order="left",
        )
        .drop(f"_{c}" for c in _POSSESSION)
        .with_columns(pl.col(column).fill_null(0.0))
    )


def three_point_luck(
    possessions: pl.DataFrame,
    plays: Mapping[int, pl.DataFrame],
    season: int,
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Points of each possession that came from threes going in more or less often than usual.

    A shooter's usual rate is his makes over his attempts in this season and the three before, a season older counting
    0.6 times as much, after adding 250 threes at the season's league rate. A possession's luck is three points times
    makes less expected makes, over the threes taken in it; 0 without a three.

    Args:
        possessions: The season's possession rows with ``game_id``, ``period`` and ``possession_number``.
        plays: Play-by-play rows by ending year with those three columns, ``person_id``, ``is_field_goal``,
            ``shot_value`` and ``is_made_shot``: :func:`~sportsdataverse.nba.nba_loaders.load_nba_stats_pbp`. Must hold
            ``season``; up to three seasons before it are read when given, later ones never. Only regular-season games
            count. WNBA plays carry no ``possession_number``, so they don't fit.
        season: The season's ending year.
        return_as_pandas: Return a pandas frame instead of a polars one.

    Returns:
        ``possessions`` in its own order with one more column:

        |col_name |types |description |
        |:---|:---|:---|
        |`three_point_luck` |`float` |Points from threes less what these shooters usually get from them. |

    Raises:
        ValueError: If ``plays`` has no rows for ``season`` or no regular-season three in it.

    Example:
        Take three-point luck out of a season before rating it::

            import polars as pl
            from sportsdataverse.nba import load_nba_stats_pbp, load_nba_stats_possessions, three_point_luck
            plays = {y: load_nba_stats_pbp([y - 1]) for y in range(2023, 2027)}  # the loaders take the starting year
            possessions = load_nba_stats_possessions([2025]).filter(pl.col("game_id").str.starts_with("002"))
            possessions = three_point_luck(possessions, plays, 2026)
            print(possessions["three_point_luck"].describe())

        See Also:
            * `hoopR`_ -- NBA data in R
            * `nba_api`_ -- stats.nba.com in Python

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _nba_api: https://github.com/swar/nba_api
    """
    out = _with_luck(
        possessions, plays, season, column="three_point_luck", shots=_threes, what="three", value=3.0, pad=LUCK_PAD
    )
    return _as_pandas(out) if return_as_pandas else out


def free_throw_luck(
    possessions: pl.DataFrame,
    plays: Mapping[int, pl.DataFrame],
    season: int,
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Points of each possession that came from free throws going in more or less often than usual.

    As :func:`three_point_luck`, for free throws: a shooter's usual rate is over this season and the three before, a
    season older counting 0.6 times as much, after adding 25 free throws at the season's league rate. Technical and
    flagrant ones count too. 0 without a free throw.

    Args:
        possessions: The season's possession rows with ``game_id``, ``period`` and ``possession_number``.
        plays: Play-by-play rows by ending year with those three columns, ``person_id``, ``action_type`` and
            ``description``: :func:`~sportsdataverse.nba.nba_loaders.load_nba_stats_pbp`. Must hold ``season``; up to
            three seasons before it are read when given, later ones never. Only regular-season games count.
        season: The season's ending year.
        return_as_pandas: Return a pandas frame instead of a polars one.

    Returns:
        ``possessions`` in its own order with one more column:

        |col_name |types |description |
        |:---|:---|:---|
        |`free_throw_luck` |`float` |Points from free throws less what these shooters usually get from them. |

    Raises:
        ValueError: If ``plays`` has no rows for ``season`` or no regular-season free throw in it.

    Example:
        Add free-throw luck next to three-point luck::

            import polars as pl
            from sportsdataverse.nba import free_throw_luck, load_nba_stats_pbp, load_nba_stats_possessions, three_point_luck
            plays = {y: load_nba_stats_pbp([y - 1]) for y in range(2023, 2027)}  # the loaders take the starting year
            possessions = load_nba_stats_possessions([2025]).filter(pl.col("game_id").str.starts_with("002"))
            possessions = free_throw_luck(three_point_luck(possessions, plays, 2026), plays, 2026)
            print(possessions.select("three_point_luck", "free_throw_luck").describe())

        See Also:
            * `hoopR`_ -- NBA data in R
            * `nba_api`_ -- stats.nba.com in Python

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _nba_api: https://github.com/swar/nba_api
    """
    out = _with_luck(
        possessions,
        plays,
        season,
        column="free_throw_luck",
        shots=_free_throws,
        what="free throw",
        value=1.0,
        pad=FREE_THROW_PAD,
    )
    return _as_pandas(out) if return_as_pandas else out


def _one_team(frame: pl.DataFrame) -> pl.DataFrame:
    """One row per player and season: the one with the most minutes, should a player be listed by team."""
    return (
        frame.with_columns(pl.col("player_id", "season").cast(pl.Int64))
        .sort("season", "player_id", "min", descending=[False, False, True])
        .unique(["season", "player_id"], keep="first", maintain_order=True)
    )


def _rates(tracking: pl.DataFrame, hustle: pl.DataFrame, season: int) -> pl.DataFrame:
    """``player_id``, ``season``, ``minutes`` and every feature as a padded rate, scaled to mean 0 and deviation 1."""
    t = _one_team(tracking.filter(pl.col("season") == season)).select(
        "player_id", "season", minutes=pl.col("min").cast(pl.Float64), *map(pl.col, TRACKING_FEATURES)
    )
    if "season_type" in hustle.columns:
        hustle = hustle.filter(pl.col("season_type") == "regular-season")
    if "per_mode" in hustle.columns:
        hustle = hustle.filter(pl.col("per_mode") == "totals")
    h = _one_team(hustle.filter(pl.col("season") == season)).select(
        "player_id", hustle_minutes=pl.col("min").cast(pl.Float64), *map(pl.col, HUSTLE_FEATURES)
    )
    both = t.join(h, on="player_id", how="left", maintain_order="left").with_columns(
        pl.exclude("player_id", "season").cast(pl.Float64).fill_null(0.0).fill_nan(0.0)
    )
    scaled = {}
    for names, minutes in ((TRACKING_FEATURES, "minutes"), (HUSTLE_FEATURES, "hustle_minutes")):
        m = both[minutes].to_numpy()
        for c in names:
            v = both[c].to_numpy()
            if not v.any() or not m.any():  # not kept that season
                scaled[c] = np.zeros(len(v))
                continue
            rate = (v + TRACKING_PAD_MINUTES * v.sum() / m.sum()) / (m + TRACKING_PAD_MINUTES)
            mean = np.average(rate, weights=m)
            scaled[c] = (rate - mean) / max(float(np.sqrt(np.average((rate - mean) ** 2, weights=m))), 1e-6)
    return both.select("player_id", "season", "minutes").with_columns(pl.Series(c, v) for c, v in scaled.items())


def _ridge(x: np.ndarray, y: np.ndarray, w: np.ndarray, penalty: float) -> np.ndarray:
    """Weighted ridge coefficients of ``y`` on ``x``; the last one is the free intercept."""
    x = np.column_stack([x, np.ones(len(x))])
    system = (x * w[:, None]).T @ x + np.diag([*np.full(x.shape[1] - 1, penalty), 0.0])
    out: np.ndarray = np.linalg.solve(system, x.T @ (w * y))
    return out


def _held_out(x: np.ndarray, y: np.ndarray, w: np.ndarray, fold: np.ndarray, penalty: float) -> float:
    """Weighted squared error on each fold of players, learned from the other folds."""
    total = 0.0
    for k in range(TRACKING_FOLDS):
        out = fold == k
        b = _ridge(x[~out], y[~out], w[~out], penalty)
        total += float((w[out] * (y[out] - x[out] @ b[:-1] - b[-1]) ** 2).sum())
    return total


def _correction(
    box_prior: pl.DataFrame,
    tracking: pl.DataFrame,
    hustle: pl.DataFrame,
    targets: pl.DataFrame,
    season: int,
    past: list[int],
) -> pl.DataFrame:
    """``player_id`` and ``d_tracking_correction`` of ``season``, learned from the seasons ``past``."""
    features = [*TRACKING_FEATURES, *HUSTLE_FEATURES]
    ids = pl.col("player_id", "season").cast(pl.Int64)
    learn = (
        pl.concat([_rates(tracking, hustle, s) for s in past])
        .join(targets.select(ids, "d_target"), on=["player_id", "season"])
        .join(box_prior.select(ids, pl.col("d_box_prior").cast(pl.Float64)), on=["player_id", "season"])
        .filter(pl.col("minutes") > TRACKING_MIN_MINUTES)
        .drop_nulls(["d_target", "d_box_prior"])
        .sort("season", "player_id")
    )
    x, w = learn.select(features).to_numpy(), learn["minutes"].to_numpy() / 1000.0
    y = (learn["d_target"] - learn["d_box_prior"]).to_numpy()
    fold = learn["player_id"].to_numpy() % TRACKING_FOLDS
    now = _rates(tracking, hustle, season)
    if len(np.unique(fold)) < 2:  # no other players to learn from
        return now.select("player_id", d_tracking_correction=pl.lit(0.0))
    penalty = min(TRACKING_PENALTIES, key=lambda p: _held_out(x, y, w, fold, p))
    rates, group = now.select(features).to_numpy(), now["player_id"].to_numpy() % TRACKING_FOLDS
    values = np.zeros(len(now))
    for k in range(TRACKING_FOLDS):
        b = _ridge(x[fold != k], y[fold != k], w[fold != k], penalty)
        values[group == k] = rates[group == k] @ b[:-1]
    return now.select("player_id", d_tracking_correction=pl.Series(values))


def tracking_box_prior(
    box_prior: pl.DataFrame,
    tracking: pl.DataFrame,
    hustle: pl.DataFrame,
    targets: pl.DataFrame,
    season: int,
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """A season's box priors with the defensive one corrected by hustle and tracking stats.

    The box score sees steals, blocks and rebounds but not who contests, boxes out or protects the rim. Fourteen stats
    of ``nba_tracking_value`` and ``nba_stats_hustle`` are read as rates a minute, each player's own padded with 400
    league-average minutes. A ridge learns from the seasons before ``season``, and from other players only, how far the
    box prior was off a player's career RAPM. What it predicts for ``season`` is added to ``d_box_prior``. Offense stays
    as it is.

    Args:
        box_prior: ``player_id``, ``season``, ``o_box_prior``, ``d_box_prior`` for ``season`` and the seasons before
            it, as :func:`~sportsdataverse.nba.nba_joint_impact.joint_impact_season` takes them.
        tracking: :func:`~sportsdataverse.nba.nba_loaders.load_nba_tracking_value` rows of those seasons.
        hustle: :func:`~sportsdataverse.nba.nba_loaders_extra.load_nba_stats_hustle_player` rows of those seasons, the
            regular season's totals.
        targets: :func:`~sportsdataverse.nba.nba_box_prior.career_rapm_target` over earlier seasons only, centered on
            ``season``. The tests used 2013-14 to the season before.
        season: The season's ending year.
        return_as_pandas: Return a pandas frame instead of a polars one.

    Returns:
        The rows of ``box_prior`` for ``season``, ``d_box_prior`` corrected, with one more column. Fewer than three
        seasons to learn from (before 2018-19), too few players to learn from, or a player without tracking stats gives
        a correction of 0.

        |col_name |types |description |
        |:---|:---|:---|
        |`d_tracking_correction` |`float` |What was added to `d_box_prior`, points per 100 possessions. |

    Raises:
        ValueError: If ``targets`` holds ``season`` or a later one: it would tell the answer.

    Example:
        Correct one season's priors (the ages need a residential IP)::

            import polars as pl
            from sportsdataverse.nba import (
                load_nba_player_impact, load_nba_stats_hustle_player, load_nba_stats_possessions,
                load_nba_tracking_value, nba_player_ages, tracking_box_prior
            )
            from sportsdataverse.nba.nba_box_prior import career_rapm_target, season_gram
            past = range(2014, 2026)
            grams = {
                y: season_gram(load_nba_stats_possessions([y - 1]).filter(pl.col("game_id").str.starts_with("002")))
                for y in past
            }
            ages = pl.concat(nba_player_ages(f"{y - 1}-{y % 100}").with_columns(season=pl.lit(y)) for y in past)
            targets = career_rapm_target(grams, ages, seasons=past, center=2026)
            years = list(range(2016, 2027))
            prior = load_nba_player_impact(years).filter(pl.col("season_type") == "Regular Season")
            hustle = load_nba_stats_hustle_player([y - 1 for y in years])
            corrected = tracking_box_prior(prior, load_nba_tracking_value(years), hustle, targets, 2026)
            print(corrected.select("player_id", "d_box_prior", "d_tracking_correction").head())

        See Also:
            * `hoopR`_ -- NBA data in R
            * `nba_api`_ -- stats.nba.com in Python

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _nba_api: https://github.com/swar/nba_api
    """
    if not targets.is_empty() and int(targets["season"].cast(pl.Int64).to_numpy().max()) >= season:
        raise ValueError(f"targets must end before {season}")
    own = box_prior.filter(pl.col("season") == season)
    kept = set(hustle["season"].cast(pl.Int64).unique()) & set(tracking["season"].cast(pl.Int64).unique())
    past = sorted(kept & set(range(HUSTLE_FIRST_SEASON, season)) & set(targets["season"].cast(pl.Int64).unique()))
    if len(past) < TRACKING_MIN_SEASONS or season not in kept or own.is_empty():
        out = own.with_columns(d_tracking_correction=pl.lit(0.0))
        return _as_pandas(out) if return_as_pandas else out
    add = _correction(box_prior, tracking, hustle, targets, season, past)
    out = (
        own.with_columns(pl.col("player_id").cast(pl.Int64))
        .join(add, on="player_id", how="left", maintain_order="left")
        .with_columns(pl.col("d_tracking_correction").fill_null(0.0))
        .with_columns(d_box_prior=pl.col("d_box_prior").cast(pl.Float64) + pl.col("d_tracking_correction"))
    )
    return _as_pandas(out) if return_as_pandas else out
