"""Team strength (BB-D19): the shared core behind ``{lg}_team_strength``.

One row per ``(season, team_id)``: adjusted offensive / defensive / net rating, strength of
schedule and strength of victory, next to the ``all`` split of BB-D3's season team rates (raw
ratings, pace and the four factors for and against).

* **Adjusted ratings, NBA / WNBA** (:func:`possession_ridge_ratings`): points per 100 on each
  possession, ridge-regressed on an offense indicator, a defense indicator and a home term
  (``+1`` home offense, ``-1`` away, ``0`` neutral site), one fit per season, through the shared
  :func:`sportsdataverse._common.ratings.opponent_adjusted_ridge`. Only the team indicators are
  penalized, so the intercept is the neutral-court league average and each side's coefficients
  sum to zero. ``adj_off_rtg`` / ``adj_def_rtg`` are the intercept plus the team's offense /
  defense coefficient: points scored / allowed per 100 against an average opponent on a neutral
  court. ``adj_net_rtg`` is their difference. The penalty is :data:`RIDGE_LAMBDA`.
* **Adjusted ratings, college: two methods side by side.**

  * ``adj_off_rtg`` / ``adj_def_rtg`` / ``adj_net_rtg`` are the published ``mbb_ratings`` /
    ``wbb_ratings`` (the :mod:`sportsdataverse.mbb.mbb_team_ratings` fixed point on ESPN
    box-score games), ``adj_o`` / ``adj_d`` / ``adj_em``. SOS and SOV use these.
  * ``adj_off_rtg_ridge`` / ``adj_def_rtg_ridge`` / ``adj_net_rtg_ridge`` are the NBA / WNBA
    possession ridge above, fit on the stats.ncaa.org possessions with ESPN's neutral-site flags.
    By default each team shrinks toward :data:`COLLEGE_RIDGE_PRIOR_REGRESSION` times its previous
    season-end rating (:func:`last_season_prior`) at :data:`COLLEGE_RIDGE_PRIOR_LAMBDA`; without the
    prior it shrinks toward average at :data:`COLLEGE_RIDGE_LAMBDA`. A possession against a
    non-Division I opponent (no ESPN team id) is left out of the fit.
* **Strength of schedule** (``sos``): the mean ``adj_net_rtg`` of the opponents of every game the
  team played, one weight per game (an opponent met four times counts four times). Opponents
  with no rating (college non-D1) are left out; ``sos_n`` counts the games that are in.
* **Strength of victory** (``sov``): the same mean over the games the team won only. ``sov_n``
  counts them. A team with no win has a null ``sov``.

Ranks, percentiles and ``_n`` for the five new metrics come from BB-D2's
:mod:`sportsdataverse._common.league_context`, within the season, among teams that played at
least half the most games any team played (the BB-D3 gate), with a floor of
:data:`~sportsdataverse._common.league_context.MIN_COHORT_TEAMS` teams. ``adj_def_rtg`` ranks low
first; ``sos`` ranks the hardest schedule first and ``sov`` the strongest wins first. The BB-D3
columns keep their own ``all``-split ranks.

**Internal** -- not re-exported at the top-level ``sportsdataverse`` package.
"""

from __future__ import annotations

import polars as pl

from sportsdataverse._common.league_context import MIN_COHORT_TEAMS, attach_ranks, attach_sample_sizes
from sportsdataverse._common.ratings import opponent_adjusted_ridge
from sportsdataverse._common.team_season_rates import _RATED as _RATES_RATED
from sportsdataverse._common.team_season_rates import RATE_ROWS_SCHEMA

__all__ = [
    "COLLEGE_RIDGE_FIT_SEASONS",
    "COLLEGE_RIDGE_LAMBDA",
    "COLLEGE_RIDGE_PRIOR_LAMBDA",
    "COLLEGE_RIDGE_PRIOR_REGRESSION",
    "COLLEGE_RIDGE_PRIOR_TARGET",
    "CONFERENCE_MIN_TEAMS",
    "ESPN_INDEPENDENTS_ID",
    "COLLEGE_TEAM_STRENGTH_SCHEMA",
    "GAMES_SCHEMA",
    "RATINGS_SCHEMA",
    "RIDGE_LAMBDA",
    "TEAM_STRENGTH_SCHEMA",
    "last_season_prior",
    "possession_ridge_ratings",
    "ridge_design",
    "schedule_strength",
    "team_strength",
]

#: league_id -> the ridge penalty, in possessions of prior weight on each team coefficient.
#: Chosen by season-disjoint, game-grouped 5-fold CV in ``tools/fit_team_strength_ridge.py``
#: (2026-11-03), the lowest pooled out-of-fold MSE of points per 100 on the doubling grid
#: 25..3200. NBA 2022-2026 -> 1600 (pooled MSE 14158.503 vs 14158.596 at 800); each held-out
#: season gets 1600 from the other four, regret <= 0.12 (2023, whose own best is 3200).
#: WNBA 2021-2025 -> 800 (pooled MSE 13398.976 vs 13399.498 at 400); each held-out season gets
#: 800, regret 0 except 2021 (0.46, own best 400). The curve is flat near the optimum: the
#: penalty moves predictions little, but it sets how far a team's rating shrinks to average.
RIDGE_LAMBDA: dict[str, float] = {"00": 1600.0, "10": 800.0}

#: league (``"mens"`` / ``"womens"``) -> the college possession ridge's penalty, by the same CV
#: in ``tools/fit_team_strength_ridge.py`` (2026-11-06) on 2016-2020, 2022 and 2023 (2021, the
#: COVID season, left out; 2024-2026 kept for ``tools/compare_college_team_strength.py``).
#: Men's -> 200 (pooled MSE 13213.271 vs 13213.332 at 100); each held-out season gets 200 from
#: the other six, regret <= 0.21 (2016, own best 100). Women's -> 50 (12293.456 vs 12293.500 at
#: 100); each held-out season gets 50, regret <= 0.022. College penalties are far below the NBA's
#: 1600: college teams spread much wider, so shrinking a rating toward average costs more.
COLLEGE_RIDGE_LAMBDA: dict[str, float] = {"mens": 200.0, "womens": 50.0}
#: league -> ``r``: with the last-season prior a college team's ridge rating is shrunk toward its
#: previous season-end rating regressed by ``r`` toward its conference's mean
#: (:func:`last_season_prior` with ``groups``; a conference of fewer than :data:`CONFERENCE_MIN_TEAMS`
#: rated teams, the independents, or a team with no conference regress toward the team mean), never
#: faded, at the penalty :data:`COLLEGE_RIDGE_PRIOR_LAMBDA`. Both are fit jointly by
#: ``tools/fit_college_ridge_prior.py`` (refit 2026-12-03, :data:`COLLEGE_RIDGE_PRIOR_TARGET`
#: ``"conference"``) on an as-of walk of the 2022-2023 seasons only (weekly cutoffs, possessions
#: strictly before each; ``r`` the no-intercept regression of season-end net on the previous
#: season-end net, both as offsets from the target, at each penalty; the penalty with the lowest train
#: as-of margin MAE). Men's: lambda 400 (train MAE 8.875 vs 8.887 at 200 and 8.897 at 800), r 0.6307.
#: Women's: lambda 200 (train 9.558 vs 9.575 at 100 and 9.596 at 400), r 0.6868. The target was
#: chosen on train too: the league-target fit, the values shipped 2026-11-25 (men's lambda 200 r
#: 0.7762, women's 200 r 0.8858), has train MAE 8.899 men's and 9.578 women's. Scored on 2024-2026,
#: conference minus league margin MAE is -0.036 +/- 0.008 men's (15,725 games) and -0.022 +/- 0.009
#: women's (14,645; SE clustered by week), -0.09 / -0.07 in weeks 1-4 and about 0 from week 9; each
#: held-out season is lower, though women's 2025 (-0.009 +/- 0.015) is within noise. Against the
#: no-prior ridge on the same rows: -0.28 men's, -0.36 women's. The fit's ``--out`` JSONs are
#: tests/fixtures/bb_team_strength/ridge_prior_*.json; the 2026-11-25 fit scored this holdout too, so
#: it is not untouched. Fading the prior over a team's first games, tested on the 2026-11-25
#: protocol, is worse.
COLLEGE_RIDGE_PRIOR_REGRESSION: dict[str, float] = {"mens": 0.6307, "womens": 0.6868}
#: league -> the ridge penalty when the last-season prior is on (fit with it; see above).
COLLEGE_RIDGE_PRIOR_LAMBDA: dict[str, float] = {"mens": 400.0, "womens": 200.0}
#: league -> the last-season prior's regression target: ``"conference"`` (the team's conference mean
#: last season, :func:`last_season_prior` ``groups``) or ``"league"`` (the team mean).
COLLEGE_RIDGE_PRIOR_TARGET: dict[str, str] = {"mens": "conference", "womens": "conference"}
#: The fewest rated Division I teams a conference needs, last season, to be a regression target of
#: its own (the ridge's last-season prior and ``preseason_prior(target="conference")``); a smaller
#: conference regresses toward the league. The same 7 as the Elo season-start rule
#: (``sportsdataverse.wexp.elo.MIN_GROUP_SIZE``; a test keeps them equal).
CONFERENCE_MIN_TEAMS: int = 7
#: ESPN's conference id for Division I independents: never a regression target of its own (it held
#: eight teams in 2011, which the size rule alone would treat as a conference).
ESPN_INDEPENDENTS_ID: str = "43"
#: The seasons :data:`COLLEGE_RIDGE_LAMBDA` was fit on: the comparison tool refuses to score them.
COLLEGE_RIDGE_FIT_SEASONS: tuple[int, ...] = (2016, 2017, 2018, 2019, 2020, 2022, 2023)

#: Adjusted team ratings, one row per (season, team).
RATINGS_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int64(),
    "team_id": pl.Int64(),
    "adj_off_rtg": pl.Float64(),
    "adj_def_rtg": pl.Float64(),
    "adj_net_rtg": pl.Float64(),
}

#: Completed games, one row per (game, team): the team, its opponent and whether it won.
GAMES_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int64(),
    "game_id": pl.Utf8(),
    "team_id": pl.Int64(),
    "opp_team_id": pl.Int64(),
    "won": pl.Boolean(),
}

_NEW: dict[str, tuple[pl.Expr, bool]] = {
    "adj_off_rtg": (pl.col("poss"), False),
    "adj_def_rtg": (pl.col("opp_poss"), True),
    "adj_net_rtg": (pl.col("poss") + pl.col("opp_poss"), False),
    "sos": (pl.col("_sos_games"), False),
    "sov": (pl.col("_sov_wins"), False),
}
#: The BB-D3 rates carried over from the ``all`` split, ranks and all.
# the twelve BB-D3 rates only, not the per-game / per-75 scoring bases the rates table also ranks
_RATES = tuple(_RATES_RATED)
_METRICS = (*_NEW, *_RATES)
# The BB-D3 gate over the season (its `all` split is the whole season).
_QUALIFIER = pl.col("games") >= 0.5 * pl.col("games").max().over("season")

#: The college possession-ridge ratings, appended after the published ones (same rank rules).
_RIDGE: dict[str, tuple[pl.Expr, bool]] = {f"{m}_ridge": _NEW[m] for m in ("adj_off_rtg", "adj_def_rtg", "adj_net_rtg")}

TEAM_STRENGTH_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int64(),
    "team_id": pl.Int64(),
    "games": pl.Int64(),
    "wins": pl.Int64(),
    "losses": pl.Int64(),
    "poss": pl.Int64(),
    "opp_poss": pl.Int64(),
    "pts": pl.Int64(),
    "opp_pts": pl.Int64(),
    **{m: pl.Float64() for m in _METRICS},
    **{f"{m}_rank": pl.Float64() for m in _METRICS},
    **{f"{m}_pct": pl.Float64() for m in _METRICS},
    **{f"{m}_n": pl.Int64() for m in _METRICS},
}

#: :data:`TEAM_STRENGTH_SCHEMA` plus the possession-ridge ratings, for ``mbb`` / ``wbb``.
COLLEGE_TEAM_STRENGTH_SCHEMA: dict[str, pl.DataType] = {
    **TEAM_STRENGTH_SCHEMA,
    **{m: pl.Float64() for m in _RIDGE},
    **{f"{m}_rank": pl.Float64() for m in _RIDGE},
    **{f"{m}_pct": pl.Float64() for m in _RIDGE},
    **{f"{m}_n": pl.Int64() for m in _RIDGE},
}


def ridge_design(rows: pl.DataFrame) -> pl.DataFrame:
    """The ridge's regression frame from the BB-D3 possession frame.

    Args:
        rows: Possessions in :data:`~sportsdataverse._common.team_season_rates.RATE_ROWS_SCHEMA`.

    Returns:
        One row per possession with both team ids: ``season``, ``game_id``, ``offense_id`` /
        ``defense_id`` (text, the ridge's team keys), ``y`` (100 * points) and ``hfa`` (``+1``
        home offense, ``-1`` away offense, ``0`` neutral site).

    Raises:
        ValueError: If a possession with both team ids has null ``points``, or is not at a neutral
            site and has a null ``offense_is_home``.
    """
    neutral = pl.col("neutral_site").fill_null(False)
    rows = rows.filter(pl.col("offense_team_id").is_not_null() & pl.col("defense_team_id").is_not_null())
    unknown = rows.filter(~neutral & pl.col("offense_is_home").is_null()).height
    if unknown:  # the hfa term would silently read these as away possessions
        raise ValueError(f"ridge_design: {unknown} non-neutral possessions have a null offense_is_home")
    if rows["points"].null_count():  # a grouped mean would drop them while the count kept them
        raise ValueError(f"ridge_design: {rows['points'].null_count()} possessions have null points")
    return rows.select(
        pl.col("season").cast(pl.Int64),
        pl.col("game_id").cast(pl.Utf8),
        pl.col("offense_team_id").cast(pl.Utf8).alias("offense_id"),
        pl.col("defense_team_id").cast(pl.Utf8).alias("defense_id"),
        (100.0 * pl.col("points").cast(pl.Float64)).alias("y"),
        pl.when(neutral).then(0.0).when(pl.col("offense_is_home")).then(1.0).otherwise(-1.0).alias("hfa"),
    )


def possession_ridge_ratings(
    rows: pl.DataFrame,
    *,
    lam: float,
    prior: pl.DataFrame | None = None,
    hfa_prior: tuple[float, float] | None = None,
) -> pl.DataFrame:
    """Adjusted offensive / defensive / net ratings from possessions, one ridge fit per season.

    Args:
        rows: Possessions in :data:`~sportsdataverse._common.team_season_rates.RATE_ROWS_SCHEMA`
            (the BB-D3 row mappers' output).
        lam: The penalty on the team coefficients, in possessions (:data:`RIDGE_LAMBDA`).
        prior: Optional prior means for the team coefficients: ``team_id`` (Int64), ``off_dev``
            and ``def_dev`` (points per 100 over / under the league average, the same scale as
            ``adj_off_rtg - intercept``). The penalty then shrinks each team toward its prior
            instead of toward average (``lam`` possessions of the prior on each side); a team
            missing from ``prior`` shrinks toward average. One prior serves every season in
            ``rows``.
        hfa_prior: Optional ``(mean, possessions)``: shrink the home term toward ``mean`` (per 100) with
            that many non-neutral possessions of weight; one target serves every season. None: free.

    Returns:
        One row per (season, team) in :data:`RATINGS_SCHEMA`, plus ``hfa``: the fitted home term,
        the home offense's edge over a neutral court in points per 100 (the away offense is the
        same amount under it). Empty input returns that schema with zero rows.

    Raises:
        KeyError: If ``rows`` is missing a schema column.
    """
    missing = sorted(set(RATE_ROWS_SCHEMA) - set(rows.columns))
    if missing:
        raise KeyError(f"rows missing columns: {missing}")
    schema = {**RATINGS_SCHEMA, "hfa": pl.Float64()}
    design = ridge_design(rows)
    if prior is not None and prior.height:
        # ridge toward a prior mean = ridge toward 0 on the residual off the prior, then add it back
        pri = prior.select(pl.col("team_id").cast(pl.Utf8), "off_dev", "def_dev")
        design = (
            design.join(
                pri.select(pl.col("team_id").alias("offense_id"), "off_dev"),
                on="offense_id",
                how="left",
                validate="m:1",
            )
            .join(
                pri.select(pl.col("team_id").alias("defense_id"), "def_dev"),
                on="defense_id",
                how="left",
                validate="m:1",
            )
            .with_columns(pl.col("off_dev", "def_dev").fill_null(0.0))
            .with_columns((pl.col("y") - pl.col("off_dev") - pl.col("def_dev")).alias("y"))
        )
    hfa_mean, hfa_lam = hfa_prior or (0.0, False)  # ridge toward a mean home term: likewise, on the residual
    design = design.with_columns((pl.col("y") - hfa_mean * pl.col("hfa")).alias("y"))
    # Possessions sharing (offense, defense, home term) share a design row: fit their mean,
    # weighted by their count. Same coefficients, and a college season (~360 teams, ~800k
    # possessions) stays a few thousand rows instead of a dense matrix of gigabytes.
    design = design.group_by("season", "offense_id", "defense_id", "hfa").agg(
        pl.col("y").mean(), pl.len().cast(pl.Float64).alias("_n")
    )
    frames = []
    for (season,), sub in design.sort("season", "offense_id", "defense_id", "hfa").group_by(
        "season", maintain_order=True
    ):
        coef, intercept, hfa = opponent_adjusted_ridge(
            sub,
            off_col="offense_id",
            def_col="defense_id",
            home_col="offense_id",
            resp_col="y",
            lam=lam,
            hfa_col="hfa",
            weight_col="_n",
            penalize_home=hfa_lam,
        )
        hfa += hfa_mean  # with no home/away contrast the term is its prior mean
        if prior is not None and prior.height:
            coef = (
                coef.join(pri.rename({"off_dev": "_po", "def_dev": "_pd"}), on="team_id", how="left", validate="1:1")
                .with_columns(
                    (pl.col("off_coef") + pl.col("_po").fill_null(0.0)).alias("off_coef"),
                    (pl.col("def_coef") + pl.col("_pd").fill_null(0.0)).alias("def_coef"),
                )
                .drop("_po", "_pd")
            )
        frames.append(
            coef.select(
                pl.lit(season, dtype=pl.Int64).alias("season"),
                pl.col("team_id").cast(pl.Int64),
                (intercept + pl.col("off_coef")).alias("adj_off_rtg"),
                (intercept + pl.col("def_coef")).alias("adj_def_rtg"),
                (pl.col("off_coef") - pl.col("def_coef")).alias("adj_net_rtg"),
                pl.lit(hfa, dtype=pl.Float64).alias("hfa"),
            )
        )
    if not frames:
        return pl.DataFrame(schema=schema)
    return pl.concat(frames).sort("season", "team_id").cast(schema)


def last_season_prior(
    prev_rows: pl.DataFrame,
    *,
    lam: float,
    regression: float,
    groups: pl.DataFrame | None = None,
    min_group_size: int = CONFERENCE_MIN_TEAMS,
) -> pl.DataFrame:
    """The prior means for :func:`possession_ridge_ratings` from one previous season's possessions.

    The previous season's ridge at ``lam`` (no prior), each team's offensive and defensive rating as
    a deviation from that season's team mean, regressed toward a target by ``regression``:
    ``target + regression * (deviation - target)``. With no ``groups`` the target is 0 (the team
    mean); with ``groups`` it is the mean deviation of the team's group last season (its conference),
    when that group holds at least ``min_group_size`` rated teams, and 0 otherwise. Built from a
    season that is over before the one it seeds, so an as-of fit never reads the season it rates.

    Args:
        prev_rows: One season's possessions in
            :data:`~sportsdataverse._common.team_season_rates.RATE_ROWS_SCHEMA`.
        lam: The ridge penalty of the previous season's fit.
        regression: The factor the deviations are shrunk by (:data:`COLLEGE_RIDGE_PRIOR_REGRESSION`).
            ``lam`` is :data:`COLLEGE_RIDGE_PRIOR_LAMBDA`, the penalty the factor was fit at.
        groups: Optional ``team_id`` (Int64) and ``group`` (text) of the previous season, one row
            per team: the regression target becomes the group mean. A team with no row, or a null
            group, keeps the team-mean target.
        min_group_size: The fewest rated teams a group needs to be a target of its own.

    Returns:
        ``team_id`` (Int64), ``off_dev``, ``def_dev``: the ``prior`` of :func:`possession_ridge_ratings`.
        Empty input returns those columns with zero rows.

    Raises:
        ValueError: If ``prev_rows`` holds more than one season, ``groups`` lacks ``team_id`` /
            ``group`` or repeats a team, or ``min_group_size`` is below 1.
    """
    schema = {"team_id": pl.Int64(), "off_dev": pl.Float64(), "def_dev": pl.Float64()}
    if min_group_size < 1:
        raise ValueError("last_season_prior: min_group_size must be at least 1")
    if groups is not None:
        if not {"team_id", "group"} <= set(groups.columns):
            raise ValueError("last_season_prior: groups needs team_id and group columns")
        if groups["team_id"].is_duplicated().any():
            raise ValueError("last_season_prior: groups must hold one row per team_id")
    if prev_rows.height == 0:
        return pl.DataFrame(schema=schema)
    if prev_rows["season"].n_unique() != 1:
        raise ValueError("last_season_prior: prev_rows must hold one season")
    final = possession_ridge_ratings(prev_rows, lam=lam).with_columns(
        _off=pl.col("adj_off_rtg") - pl.col("adj_off_rtg").mean(),
        _def=pl.col("adj_def_rtg") - pl.col("adj_def_rtg").mean(),
    )
    if groups is None:
        final = final.with_columns(_t_off=pl.lit(0.0), _t_def=pl.lit(0.0))
    else:
        g = groups.select(pl.col("team_id").cast(pl.Int64), pl.col("group").cast(pl.Utf8))
        big = pl.col("group").is_not_null() & (pl.len().over("group") >= min_group_size)
        final = final.join(g, on="team_id", how="left", validate="1:1").with_columns(
            _t_off=pl.when(big).then(pl.col("_off").mean().over("group")).otherwise(0.0),
            _t_def=pl.when(big).then(pl.col("_def").mean().over("group")).otherwise(0.0),
        )
    return final.select(
        "team_id",
        (pl.col("_t_off") + regression * (pl.col("_off") - pl.col("_t_off"))).alias("off_dev"),
        (pl.col("_t_def") + regression * (pl.col("_def") - pl.col("_t_def"))).alias("def_dev"),
    ).cast(schema)


def schedule_strength(games: pl.DataFrame, ratings: pl.DataFrame) -> pl.DataFrame:
    """Wins, losses, strength of schedule and strength of victory from completed games.

    Args:
        games: Completed games in :data:`GAMES_SCHEMA`, one row per (game, team).
        ratings: Adjusted ratings with ``season``, ``team_id`` and ``adj_net_rtg``.

    Returns:
        One row per (season, team): ``wins``, ``losses``, ``sos`` (the mean opponent
        ``adj_net_rtg`` over the team's games, one weight per game), ``sov`` (the same over its
        wins), and ``_sos_games`` / ``_sov_wins`` (the games and wins against a rated opponent).

    Raises:
        TypeError: If the season or team-id dtypes of ``games`` and ``ratings`` differ.
    """
    opp = ratings.select("season", pl.col("team_id").alias("opp_team_id"), pl.col("adj_net_rtg").alias("_opp"))
    for key in ("season", "opp_team_id"):
        if games.schema[key] != opp.schema[key]:
            raise TypeError(f"{key} dtype differs: games {games.schema[key]}, ratings {opp.schema[key]}")
    won = pl.col("won")
    return (
        games.join(opp, on=["season", "opp_team_id"], how="left", validate="m:1")
        .group_by("season", "team_id")
        .agg(
            won.sum().cast(pl.Int64).alias("wins"),
            (~won).sum().cast(pl.Int64).alias("losses"),
            pl.col("_opp").mean().alias("sos"),
            pl.col("_opp").filter(won).mean().alias("sov"),
            pl.col("_opp").count().cast(pl.Int64).alias("_sos_games"),
            pl.col("_opp").filter(won).count().cast(pl.Int64).alias("_sov_wins"),
        )
    )


def team_strength(
    rates: pl.DataFrame, ratings: pl.DataFrame, games: pl.DataFrame, *, ridge: pl.DataFrame | None = None
) -> pl.DataFrame:
    """The team-strength table: BB-D3's ``all`` split plus adjusted ratings, SOS and SOV.

    Args:
        rates: A ``*_team_season_rates`` frame (:data:`~sportsdataverse._common.team_season_rates.TEAM_SEASON_RATES_SCHEMA`); only the
            ``all`` split is used.
        ratings: Adjusted ratings in :data:`RATINGS_SCHEMA` (extra columns are ignored). SOS and
            SOV are averaged over these.
        games: Completed games in :data:`GAMES_SCHEMA`.
        ridge: College only: a second set of adjusted ratings in :data:`RATINGS_SCHEMA` (the
            possession ridge), published beside ``ratings`` as ``adj_*_rtg_ridge`` with their own
            ranks, percentiles and ``_n``. SOS and SOV do not use it.

    Returns:
        One row per (season, team) of ``rates`` in :data:`TEAM_STRENGTH_SCHEMA`, or
        :data:`COLLEGE_TEAM_STRENGTH_SCHEMA` when ``ridge`` is given, sorted by season and team. A
        team with no rating has null adjusted ratings, and no ranks for them; a team with no
        completed game has null ``wins`` / ``losses`` / ``sos`` / ``sov``.

    Raises:
        TypeError: If a join key's dtype differs between the inputs.
    """
    base = rates.filter(pl.col("split") == "all").drop("split")
    rated = ratings.select(list(RATINGS_SCHEMA))
    record = schedule_strength(games.select(list(GAMES_SCHEMA)), rated)
    new, schema = dict(_NEW), TEAM_STRENGTH_SCHEMA
    extra = [("ratings", rated), ("games", record)]
    if ridge is not None:
        ridged = ridge.select(list(RATINGS_SCHEMA)).rename({m.removesuffix("_ridge"): m for m in _RIDGE})
        extra.append(("ridge", ridged))
        new, schema = {**_NEW, **_RIDGE}, COLLEGE_TEAM_STRENGTH_SCHEMA
    for name, frame in extra:
        for key in ("season", "team_id"):
            if base.schema[key] != frame.schema[key]:
                raise TypeError(f"{key} dtype differs: rates {base.schema[key]}, {name} {frame.schema[key]}")
    out = base
    for _, frame in extra:
        out = out.join(frame, on=["season", "team_id"], how="left", validate="1:1")
    return (
        out.pipe(
            attach_ranks,
            list(new),
            min_cohort=MIN_COHORT_TEAMS,
            by=("season",),
            lower_is_better=tuple(m for m, (_, low) in new.items() if low),
            qualifier=_QUALIFIER,
        )
        .pipe(attach_sample_sizes, {m: e.fill_null(0) for m, (e, _) in new.items()})
        .sort("season", "team_id")
        .select(list(schema))
        .cast(schema)
    )
