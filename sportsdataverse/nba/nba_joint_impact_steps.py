"""Further steps for the joint impact rating, NBA only and off by default.

Other public ratings describe steps that :func:`~sportsdataverse.nba.nba_joint_impact.joint_impact_season` leaves out.
Each one is here as a function that can be used or skipped by itself:

* :func:`lineup_context` adds to every possession what home court and the score explain, how recent it is and whether it
  is a playoff one. :func:`adjusted_points` takes that, and shooting luck, out of the points, for the long-run
  ratings the box prior learns from.
* :func:`combine_box_priors` puts several versions of the box prior together, each change by its own amount, and
  :func:`boosted_box_misses` adds what boosted trees still find in the box prior's misses.
* :func:`moved_seasons` says who changed teams.
* :func:`fading_rapm` is a plus-minus over several seasons, older ones counting less, pulled toward zero or toward a
  box prior. :func:`career_blend` weighs it against the box score by the length of a career.
* :func:`estimated_impact` is the rating from the box score alone, and :func:`impact_wins` turns a rating into wins.

No published file reads any of this. How much each step did for next season's games is in
``tools/models/joint_impact/every_step.py``.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Mapping, Sequence

import numpy as np
import pandas as pd
import polars as pl
from scipy.linalg import cho_factor, cho_solve

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse._common.player_war import PTS_PER_WIN, REPLACEMENT_LEVEL
from sportsdataverse.nba.nba_box_prior import BOX_PRIOR_FOLDS, SeasonGram, _time_weight
from sportsdataverse.nba.nba_rapm import RAPM_PENALTY, build_rapm_design

#: Days after which a possession counts half in ``recency``. A priori.
RECENCY_HALF_LIFE: float = 365.0

#: A lead beyond this many points counts as this many. A priori.
LEAD_LIMIT: float = 30.0

#: Penalty of :func:`fading_rapm`, in possessions.
FADING_PENALTY: float = 3000.0

#: Possessions of a career, both sides, at which :func:`career_blend` trusts lineups and box score alike: offense, defense.
BLEND_POSS: tuple[float, float] = (10000.0, 6000.0)

#: ``decay`` of :func:`fading_rapm` and ``weight`` of :func:`career_blend` with every step on. The weight is near what the
#: walk-forward fits picked, the decay is a priori.
FULL_BLEND: dict[str, float] = {"decay": 0.6, "weight": 0.15}

#: Amounts for :func:`combine_box_priors` with every step on, fitted with
#: :data:`~sportsdataverse.nba.nba_joint_impact.JOINT_IMPACT_FULL_PARAMS`. ``line``, ``target_*``: that version less the
#: plain box prior; ``shot_mix``: less the ``line`` version; ``tracking``: with the correction less without;
#: ``trees``: the boosted misses.
FULL_BOX_AMOUNTS: dict[str, float] = {
    "line": 0.846241,
    "shot_mix": 0.433741,
    "target_luck": 1.62499,
    "target_context": 0.195943,
    "target_playoffs": -0.143946,
    "tracking": 1.25822,
    "trees": 0.140701,
}

#: Trees of :func:`boosted_box_misses`: few and shallow, because little is left to find. A priori.
_TREES = {
    "learning_rate": 0.05,
    "max_iter": 80,
    "max_leaf_nodes": 8,
    "min_samples_leaf": 100,
    "l2_regularization": 10.0,
    "early_stopping": False,
    "random_state": 42,
}

_LINEUP = [f"{side}_player_{i}" for side in ("off", "def") for i in range(1, 6)]


def _game_id(column: str = "game_id") -> pl.Expr:
    return pl.col(column).cast(pl.Utf8).str.zfill(10)


def lineup_context(
    possessions: pl.DataFrame,
    logs: pl.DataFrame,
    *,
    as_of: dt.date | None = None,
    half_life: float = RECENCY_HALF_LIFE,
    penalty: float = RAPM_PENALTY["00"],
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """What home court and the score explain of each possession, how recent it is, and whether it is a playoff one.

    A team scores more at home and less when it leads. Both effects are fitted on the season's possessions beside the
    ten players on the floor, so a good team's leads aren't taken for an effect of leading. What they explain is given
    per possession, centered, and the rating takes out as much of it as ``context_share`` says.

    Args:
        possessions: A season's possession rows with ``game_id``, ``period``, ``possession_number``, ``points``,
            ``offense_team_id`` and both lineups.
        logs: Player or team game logs of the same games: ``game_id``, ``team_id``, ``matchup`` and ``game_date``.
        as_of: The date ``recency`` counts back from. Default the last game in ``possessions``.
        half_life: Days after which a possession counts half in ``recency``.
        penalty: Ridge penalty of the ten players in that fit.
        return_as_pandas: Return a pandas frame instead of a polars one.

    Returns:
        ``possessions`` in its own order with three more columns:

        |col_name |types |description |
        |:---|:---|:---|
        |`context_points` |`float` |Points that home court and the score explain, 0 on average. |
        |`recency` |`float` |Half for each `half_life` days before `as_of`, 1 on the day. |
        |`playoffs` |`bool` |Whether the game is a playoff game. |

    Raises:
        ValueError: If a game of ``possessions`` has no date in ``logs``.

    Example:
        Rate a season with the controls and the playoffs in::

            from dataclasses import replace
            from sportsdataverse.nba.nba_joint_impact import JOINT_IMPACT_PARAMS, joint_impact_season
            rows = lineup_context(possessions, logs)
            p = replace(JOINT_IMPACT_PARAMS["00"], context_share=0.4, recency_share=0.4, playoff_share=0.5)
            ratings, state = joint_impact_season(rows, box_prior, ages, 2026, params=p)

        See Also:
            * `hoopR`_ -- NBA data in R
            * `nba_api`_ -- stats.nba.com in Python

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _nba_api: https://github.com/swar/nba_api
    """
    sides = logs.select(
        _g=_game_id(),
        _t=pl.col("team_id").cast(pl.Int64),
        _home=pl.col("matchup").str.contains(" vs. ", literal=True).cast(pl.Float64),
        _day=pl.col("game_date").cast(pl.Utf8).str.slice(0, 10).str.to_date(),
    ).unique(["_g", "_t"], keep="first", maintain_order=True)
    days = sides.select("_g", "_day").unique("_g", keep="first", maintain_order=True)
    first = pl.col("_t") == pl.col("_t").first().over("_g")
    signed = pl.col("points").cast(pl.Float64) * pl.col("_sign")
    rows = (
        possessions.with_row_index("_row")
        .with_columns(_g=_game_id(), _t=pl.col("offense_team_id").cast(pl.Int64))
        .sort("_g", "period", "possession_number", maintain_order=True)
        .with_columns(_sign=pl.when(first).then(1.0).otherwise(-1.0))
        .with_columns(_lead=(signed.cum_sum().over("_g") - signed) * pl.col("_sign"))
        .join(sides.select("_g", "_t", "_home"), on=["_g", "_t"], how="left")
        .join(days, on="_g", how="left")
        .with_columns(pl.col("_home").fill_null(0.5), pl.col("_lead").clip(-LEAD_LIMIT, LEAD_LIMIT))
        .sort("_row")
    )
    if rows["_day"].null_count():
        raise ValueError("a game of the possessions has no date in the logs")
    full = rows.drop_nulls(_LINEUP)
    effects, means = np.zeros(2), np.zeros(2)
    if not full.is_empty():
        X, y, _ = build_rapm_design(full)
        Z = full.select("_home", "_lead").to_numpy()
        means = Z.mean(axis=0)
        Z = np.column_stack([np.ones(len(Z)), Z - means])
        y = np.asarray(y, dtype=np.float64)
        XZ = np.asarray(X.T @ Z)
        inverse = np.linalg.pinv(Z.T @ Z)
        left = (X.T @ X).toarray() - XZ @ inverse @ XZ.T
        left[np.diag_indices_from(left)] += penalty
        players = cho_solve(cho_factor(left, lower=True), np.asarray(X.T @ y).ravel() - XZ @ inverse @ (Z.T @ y))
        effects = (inverse @ (Z.T @ y - XZ.T @ players))[1:]
    end = rows["_day"].max() if as_of is None else as_of
    age = (pl.lit(end) - pl.col("_day")).dt.total_days().clip(lower_bound=0).cast(pl.Float64)
    out = rows.with_columns(
        context_points=(pl.col("_home") - means[0]) * effects[0] + (pl.col("_lead") - means[1]) * effects[1],
        recency=(-age / half_life * float(np.log(2.0))).exp(),
        playoffs=pl.col("_g").str.slice(2, 1) == "4",
    ).drop("_row", "_g", "_t", "_sign", "_lead", "_home", "_day")
    return _as_pandas(out) if return_as_pandas else out


def adjusted_points(
    possessions: pl.DataFrame, *, luck_share: float = 0.0, free_throw_share: float = 0.0, context_share: float = 0.0
) -> pl.DataFrame:
    """Possessions whose ``points`` leave out a share of shooting luck and of what home court and the score explain.

    For :func:`~sportsdataverse.nba.nba_box_prior.season_gram`, so that the long-run rating the box prior learns from
    is free of them too. Keep the playoff rows in, and the target counts the playoffs.

    Args:
        possessions: Possession rows with ``three_point_luck`` (for ``luck_share``), ``free_throw_luck`` (for
            ``free_throw_share``) and ``context_points`` (for ``context_share``).
        luck_share: Share of ``three_point_luck`` taken out.
        free_throw_share: Share of ``free_throw_luck`` taken out.
        context_share: Share of ``context_points`` taken out.

    Returns:
        ``possessions`` with new ``points``.

    Example:
        A season's sums without three quarters of the luck::

            from sportsdataverse.nba.nba_box_prior import season_gram
            gram = season_gram(adjusted_points(three_point_luck(possessions, plays, 2026), luck_share=0.75))
    """
    points = pl.col("points").cast(pl.Float64)
    for share, column in (
        (luck_share, "three_point_luck"),
        (free_throw_share, "free_throw_luck"),
        (context_share, "context_points"),
    ):
        if share:
            points = points - share * pl.col(column)
    return possessions.with_columns(points=points)


def combine_box_priors(
    base: pl.DataFrame, changes: Mapping[str, tuple[pl.DataFrame, pl.DataFrame]], amounts: Mapping[str, float]
) -> pl.DataFrame:
    """One box prior from several: the base plus an amount of each change.

    A change is the difference between two priors that differ in one step, so steps that overlap can be weighed together
    instead of picking one of them. The amounts are fitted on next season's games with the rating's other settings.

    Args:
        base: ``player_id``, ``season``, ``o_box_prior``, ``d_box_prior``.
        changes: By name, the priors with and without the step, both with those columns. A player missing from either
            keeps what he has.
        amounts: By name, how much of the change to add; 1 takes all of it.

    Returns:
        ``base`` with new ``o_box_prior`` and ``d_box_prior``.

    Raises:
        ValueError: If a change has no amount, an amount has no change, or a frame lists a player-season twice.

    Example:
        Half of what a target with the playoffs in changes::

            prior = combine_box_priors(window, {"playoffs": (with_playoffs, window)}, {"playoffs": 0.5})
    """
    if set(changes) != set(amounts):
        raise ValueError(f"changes {sorted(changes)} and amounts {sorted(amounts)} must have the same names")
    keys, sides = ["player_id", "season"], ["o_box_prior", "d_box_prior"]
    ids = [pl.col(c).cast(pl.Int64) for c in keys]
    out = base.with_columns(ids)
    if out.select(keys).is_duplicated().any():
        raise ValueError("base lists a player-season twice")
    for name, pair in changes.items():
        with_, without = (f.select(*ids, *(pl.col(c).cast(pl.Float64) for c in sides)) for f in pair)
        for frame in (with_, without):
            if frame.select(keys).is_duplicated().any():
                raise ValueError(f"{name} lists a player-season twice")
        change = with_.join(without, on=keys, suffix="_without").select(
            *keys, *((pl.col(c) - pl.col(f"{c}_without")).alias(f"_{c}") for c in sides)
        )
        out = (
            out.join(change, on=keys, how="left", maintain_order="left")
            .with_columns(
                pl.col(c).cast(pl.Float64) + amounts[name] * pl.col(f"_{c}").fill_null(0.0).fill_nan(0.0) for c in sides
            )
            .drop(f"_{c}" for c in sides)
        )
    return out


def boosted_box_misses(
    panel: pl.DataFrame, features: pl.DataFrame, columns: Sequence[str], *, season: int
) -> pl.DataFrame:
    """What boosted trees find in the box prior's misses on the long-run rating.

    The box prior is a straight line in every stat. Trees are fitted on what that line missed in other seasons, so they
    only add what a line can't say. A player's own rows are never used for him, as in
    :func:`~sportsdataverse.nba.nba_box_prior.train_box_prior`.

    Args:
        panel: Rows of other seasons: ``player_id``, ``season``, ``poss``, ``def_poss``, ``o_miss`` and ``d_miss``
            (the long-run rating less the prior) and ``columns``.
        features: The season's rows with ``player_id`` and ``columns``.
        columns: What the trees read.
        season: The season the prior is for.

    Returns:
        ``player_id``, ``season``, ``o_boost``, ``d_boost`` in points per 100 possessions.

    Raises:
        ValueError: If ``panel`` holds a row of ``season``.

    Example:
        Add them to a prior::

            add = boosted_box_misses(panel, features, BOX_PRIOR_FEATURES, season=2026)
    """
    from sklearn.ensemble import HistGradientBoostingRegressor

    if panel.filter(pl.col("season") == season).height:
        raise ValueError(f"the panel holds rows of the prior's own season {season}")
    weight = (panel["poss"] + panel["def_poss"]).to_numpy() / 2.0
    weight = weight * _time_weight(panel["season"].to_numpy(), season, 4.0)
    fold, group = (f["player_id"].to_numpy().astype(np.int64) % BOX_PRIOR_FOLDS for f in (panel, features))
    learn, now = (f.select(columns).to_numpy().astype(np.float64) for f in (panel, features))
    found = {}
    for side in "od":
        miss, add = panel[f"{side}_miss"].to_numpy(), np.zeros(len(now))
        for k in np.unique(group):
            rows = (fold != k) & (weight > 50.0)
            trees = HistGradientBoostingRegressor(**_TREES).fit(learn[rows], miss[rows], sample_weight=weight[rows])
            add[group == k] = trees.predict(now[group == k])
        found[f"{side}_boost"] = add
    return features.select(pl.col("player_id").cast(pl.Int64), pl.lit(season, pl.Int64).alias("season")).with_columns(
        pl.Series(c, v) for c, v in found.items()
    )


def moved_seasons(games: pl.DataFrame) -> pl.DataFrame:
    """The seasons each player began with another team than he ended the one before with.

    Args:
        games: One row per player-game: ``player_id``, ``team_id``, ``season`` and ``game_date``.

    Returns:
        ``player_id`` and ``moved_seasons``, a list of ending years, for every player of ``games``. A player who
        missed a whole season is compared with the last one he played.

    Example:
        The ``players`` frame of :func:`~sportsdataverse.nba.nba_joint_impact.joint_impact_season`::

            players = bio.join(moved_seasons(games), on="player_id", how="left")
    """
    teams = (
        games.select(pl.col("player_id", "team_id", "season").cast(pl.Int64), "game_date")
        .sort("player_id", "game_date", maintain_order=True)
        .group_by("player_id", "season", maintain_order=True)
        .agg(first=pl.col("team_id").first(), last=pl.col("team_id").last())
        .sort("player_id", "season")
        .with_columns(moved=(pl.col("first") != pl.col("last").shift(1).over("player_id")).fill_null(False))
    )
    return teams.group_by("player_id", maintain_order=True).agg(moved_seasons=pl.col("season").filter(pl.col("moved")))


def fading_rapm(
    grams: Mapping[int, SeasonGram],
    season: int,
    *,
    decay: float,
    penalty: float = FADING_PENALTY,
    prior: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """Plus-minus over every season given up to ``season``, each older one counting ``decay`` times as much.

    Args:
        grams: :func:`~sportsdataverse.nba.nba_box_prior.season_gram` by season. Seasons after ``season`` are left
            out. With one season this is an ordinary regularized plus-minus.
        season: The season rated.
        decay: Weight of a season against the one after it, above 0 and at most 1.
        penalty: Ridge penalty in possessions.
        prior: What ratings are pulled toward: ``player_id``, ``o_prior``, ``d_prior`` per 100 possessions. Zero
            without it, and for players it lacks.

    Returns:
        One row per player of ``season``: ``player_id``, ``season``, ``o_fading_rapm``, ``d_fading_rapm`` per 100
        possessions (above zero is good on both sides) and ``faded_poss``, possessions on both sides over the seasons
        with the same weights.

    Raises:
        ValueError: If ``season`` has no sums or ``decay`` is outside (0, 1].

    Example:
        Eight seasons, each counting 0.6 of the next::

            rating = fading_rapm({y: season_gram(possessions[y]) for y in range(2019, 2027)}, 2026, decay=0.6)
    """
    if season not in grams:
        raise ValueError(f"no sums for {season}")
    if not 0 < decay <= 1:
        raise ValueError(f"decay must be in (0, 1], got {decay}")
    years = [y for y in sorted(grams) if y <= season]
    ids = np.unique(np.concatenate([grams[y].pids for y in years]))
    n = ids.size
    left, right, faded = np.zeros((2 * n, 2 * n)), np.zeros(2 * n), np.zeros(n)
    for y in years:
        g, w = grams[y], decay ** (season - y)
        at = np.searchsorted(ids, g.pids)
        both = np.concatenate([at, at + n])
        left[np.ix_(both, both)] += w * (g.gram - np.outer(g.counts, g.counts) / g.n)
        right[both] += w * (g.xty - g.counts * g.ysum / g.n)
        faded[at] += w * (g.counts[: at.size] + g.counts[at.size :])
    start = np.zeros(2 * n)
    if prior is not None:
        own = pl.DataFrame({"player_id": ids}).join(
            prior.select(pl.col("player_id").cast(pl.Int64), pl.col("o_prior", "d_prior").cast(pl.Float64)),
            on="player_id",
            how="left",
            maintain_order="left",
            validate="1:1",
        )
        values = own.select("o_prior", -pl.col("d_prior")).fill_null(0.0).fill_nan(0.0).to_numpy()
        start = values.T.ravel() / 100.0
    right = right - left @ start
    left[np.diag_indices_from(left)] += penalty
    coef = 100.0 * (start + cho_solve(cho_factor(left, lower=True, overwrite_a=True), right))
    now = np.searchsorted(ids, grams[season].pids)
    return pl.DataFrame(
        {
            "player_id": ids[now],
            "season": np.full(now.size, season, dtype=np.int64),
            "o_fading_rapm": coef[now],
            "d_fading_rapm": -coef[now + n],
            "faded_poss": faded[now],
        }
    )


def career_blend(
    ratings: pl.DataFrame,
    on_court: pl.DataFrame,
    box_prior: pl.DataFrame,
    *,
    weight: float,
    half: tuple[float, float] = BLEND_POSS,
) -> pl.DataFrame:
    """Move projections toward a blend of box score and plus-minus that trusts plus-minus more as a career grows.

    On each side the blend is ``h`` times the plus-minus and ``1 - h`` times the box prior, with ``h`` the faded
    possessions over themselves plus ``half``. ``weight`` of its gap to ``joint_impact`` is added to
    ``projected_rating``; the gap is centered, so the league's level stays.

    Args:
        ratings: A season of :func:`~sportsdataverse.nba.nba_joint_impact.joint_impact_season`.
        on_court: The same season of :func:`fading_rapm` without a prior.
        box_prior: ``player_id``, ``season``, ``o_box_prior``, ``d_box_prior``.
        weight: How far projections move, 0 to 1.
        half: Faded possessions at which both count the same, offense and defense.

    Returns:
        ``ratings`` with ``o_career_blend`` and ``d_career_blend``, null without a box prior, and a new
        ``projected_rating``.

    Raises:
        ValueError: If ``weight`` is outside [0, 1].

    Example:
        With the weight of the walk-forward fits::

            rows = career_blend(ratings, fading_rapm(grams, 2026, decay=0.6), box_prior, weight=0.15)
    """
    if not 0 <= weight <= 1:
        raise ValueError(f"weight must be in [0, 1], got {weight}")
    keys = ["player_id", "season"]
    ids = [pl.col(c).cast(pl.Int64) for c in keys]
    court = on_court.select(*ids, "o_fading_rapm", "d_fading_rapm", "faded_poss")
    box = box_prior.select(*ids, _o_box="o_box_prior", _d_box="d_box_prior")
    poss = pl.col("off_poss") + pl.col("def_poss")
    rows = ratings.join(court, on=keys, how="left", maintain_order="left", validate="1:1").join(
        box, on=keys, how="left", maintain_order="left", validate="m:1"
    )

    def side(s: str, at: float) -> pl.Expr:
        plus = pl.col(f"{s}_fading_rapm")
        share = pl.col("faded_poss") / (pl.col("faded_poss") + at)
        return share * (plus - (plus * poss).sum() / poss.sum()) + (1.0 - share) * pl.col(f"_{s}_box")

    rows = rows.with_columns(o_career_blend=side("o", half[0]), d_career_blend=side("d", half[1]))
    gap = pl.col("o_career_blend") + pl.col("d_career_blend") - pl.col("joint_impact")
    level = (gap * poss).sum() / poss.filter(gap.is_not_null()).sum()
    return rows.with_columns(projected_rating=pl.col("projected_rating") + weight * (gap - level).fill_null(0.0)).drop(
        "o_fading_rapm", "d_fading_rapm", "faded_poss", "_o_box", "_d_box"
    )


def estimated_impact(ratings: pl.DataFrame, box_prior: pl.DataFrame) -> pl.DataFrame:
    """Add what the box score alone says of each player, beside the rating that also read the lineups and his past.

    The two differ where the lineups, or earlier seasons, disagree with the box score.

    Args:
        ratings: Rows of :func:`~sportsdataverse.nba.nba_joint_impact.joint_impact_season`.
        box_prior: The box prior those ratings read: ``player_id``, ``season``, ``o_box_prior``, ``d_box_prior``.

    Returns:
        ``ratings`` with ``o_estimated_impact``, ``d_estimated_impact`` and ``estimated_impact`` in points per 100
        possessions, centered over each season's possessions; null for a player without both sides of a box prior.

    Example:
        Who is better than his box score says::

            rows = estimated_impact(ratings, box_prior)
            rows.with_columns(beyond=pl.col("joint_impact") - pl.col("estimated_impact")).sort("beyond")
    """
    keys = ["player_id", "season"]
    own = box_prior.select(
        *(pl.col(c).cast(pl.Int64) for c in keys), **{f"{s}_estimated_impact": pl.col(f"{s}_box_prior") for s in "od"}
    )
    w = pl.col("off_poss") + pl.col("def_poss")
    sides = [f"{s}_estimated_impact" for s in "od"]

    def centered(c: str) -> pl.Expr:
        return pl.col(c) - (pl.col(c) * w).sum().over("season") / w.filter(pl.col(c).is_not_null()).sum().over("season")

    return (
        ratings.join(own, on=keys, how="left", maintain_order="left", validate="1:1")
        .with_columns(pl.col(c).cast(pl.Float64).fill_nan(None) for c in sides)
        .with_columns(pl.when(pl.all_horizontal(pl.col(sides).is_not_null())).then(pl.col(sides)))
        .with_columns(centered(c) for c in sides)
        .with_columns(estimated_impact=pl.sum_horizontal(sides, ignore_nulls=False))
    )


def impact_wins(
    ratings: pl.DataFrame,
    *,
    rating: str = "joint_impact",
    replacement_level: float = REPLACEMENT_LEVEL["nba"],
    pts_per_win: float = PTS_PER_WIN["nba"],
) -> pl.DataFrame:
    """Wins above a replacement player that a rating is worth over the possessions played.

    The level and the points of a win are those of :func:`~sportsdataverse.nba.nba_player_war.nba_player_war`. Unlike
    it, this does not move ratings so that teammates add up to their team's margin.

    Args:
        ratings: Rows with ``off_poss``, ``def_poss`` and ``rating``, in points per 100 possessions.
        rating: The column to turn into wins, ``"joint_impact"`` or ``"estimated_impact"``.
        replacement_level: Rating of a replacement player.
        pts_per_win: Points of margin in one win.

    Returns:
        ``ratings`` with ``<rating>_wins`` and, when ``<rating>_sd`` is there, ``<rating>_wins_sd``, which leaves out
        how sure the replacement level is.

    Example:
        Wins by both versions of the rating::

            rows = impact_wins(impact_wins(estimated_impact(ratings, box_prior)), rating="estimated_impact")
    """
    per_point = (pl.col("off_poss") + pl.col("def_poss")) / 2.0 / 100.0 / pts_per_win
    out = {f"{rating}_wins": (pl.col(rating) - replacement_level) * per_point}
    if f"{rating}_sd" in ratings.columns:
        out[f"{rating}_wins_sd"] = pl.col(f"{rating}_sd") * per_point
    return ratings.with_columns(**out)
