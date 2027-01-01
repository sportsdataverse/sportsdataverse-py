"""Adjusted-efficiency team-rating engine (model ①) for the prediction stack.

Computes opponent-adjusted offensive/defensive efficiency (points per 100
possessions against an average opponent) from schedule results + per-team boxscores. The pieces:

* :func:`raw_game_efficiency` -- per-team, per-game possessions + raw
  offensive/defensive efficiency.
* :func:`adjust_efficiency` -- iterative opponent adjustment → AdjO / AdjD /
  AdjEM.
* :func:`adjust_tempo` -- opponent-adjusted tempo.
* :func:`mbb_team_ratings` -- public per-team-season entry point.

Algorithms here are league-agnostic; league-specific constants (HFA, tempo /
efficiency baselines) come from
:func:`sportsdataverse.mbb.mbb_prediction_constants.get_constants`.
"""

from __future__ import annotations

import warnings
from typing import TYPE_CHECKING

import numpy as np
import polars as pl

from sportsdataverse._common import SeasonListLoader as _SeasonListLoader
from sportsdataverse._temporal import as_date

from sportsdataverse._common.possessions import PRO_FT_POSSESSION_WEIGHT
from sportsdataverse._common.ratings import (
    drop_unusable_possession_rows,
    id_text,
    iterative_opponent_adjust,
    overtime_periods,
    regulation_possessions,
)
from sportsdataverse.errors import InsufficientInputError
from sportsdataverse.mbb.mbb_loaders import load_mbb_player_boxscore, load_mbb_schedule, load_mbb_team_boxscore
from sportsdataverse.mbb.mbb_prediction_constants import GAME_MINUTES, get_constants
from sportsdataverse.mbb.mbb_rating_sources import (
    PACE_PRIOR_POSS,
    SCORE_ONLY_SEASONS,
    division_one_games,
    fill_from_ncaa_box,
)

if TYPE_CHECKING:
    import pandas as pd


_EFF_SCHEMA: dict[str, pl.DataType] = {
    "game_id": pl.Utf8,
    "season": pl.Int64,
    "date": pl.Date,
    "team_id": pl.Utf8,
    "opp_team_id": pl.Utf8,
    "is_home": pl.Boolean,
    "neutral_site": pl.Boolean,
    "poss": pl.Float64,
    "off_eff": pl.Float64,
    "def_eff": pl.Float64,
    "ot_periods": pl.Int64,
}

_BOX_REQUIRED = (
    "game_id",
    "team_id",
    "field_goals_attempted",
    "offensive_rebounds",
    "turnovers",
    "free_throws_attempted",
    "team_score",
)
_SCHED_REQUIRED = ("game_id", "season", "date", "home_team_id", "away_team_id", "neutral_site")


# A season with more than this share of its games still at 0 turnovers is refused.
_MAX_ZERO_TURNOVER_GAME_SHARE = 0.10


def _turnovers(team_box: pl.DataFrame) -> pl.Expr:
    """Per-row turnover count: ``turnovers``, else the legacy ``team_turnovers`` key.

    ESPN's WBB box for 2009-2012 files each team's turnover total (the player
    turnovers -- pbp turnover counts match it 91-96% exactly) under
    ``teamTurnovers``, with ``turnovers`` and ``totalTurnovers`` both 0; from
    2013 it sits under ``turnovers``. A row takes ``team_turnovers`` only when
    ``turnovers`` AND ``total_turnovers`` are both 0 (or null), decided row by
    row -- a modern row with real team turnovers keeps its ``turnovers``.
    Frames without the extra columns (the mbb fixtures, older frames) use
    ``turnovers`` as-is.
    """
    tov = pl.col("turnovers").cast(pl.Float64)
    if "team_turnovers" not in team_box.columns:
        return tov
    total = pl.col("total_turnovers").cast(pl.Float64) if "total_turnovers" in team_box.columns else pl.lit(None)
    legacy = (tov.fill_null(0.0) == 0.0) & (total.fill_null(0.0) == 0.0)
    return pl.when(legacy).then(pl.coalesce(pl.col("team_turnovers").cast(pl.Float64), tov)).otherwise(tov)


class _NoTurnoversError(InsufficientInputError):
    """The box carries no turnovers in too many of a season's games (the one refusal the pace prior answers)."""


def _drop_zero_turnover_games(paired: pl.DataFrame) -> pl.DataFrame:
    """Drop games in which either team still has 0 turnovers; refuse a season if >10% do.

    A box with no turnovers is almost always a missing value, not a value:
    ESPN's WBB box has none under any key through 2008 (only 10 of 1,761 2008
    games carry any) and for 99 of 1,295 games in 2009. Zeros are not nulls, so no null check sees it,
    and the possession estimate silently loses its turnover term (~16 of ~71
    possessions per team-game). Both teams' rows go, because ``poss`` averages
    the two sides. The damage is not a constant rescale that a level band could
    absorb: each team's poss is understated by its own turnover count, so a
    season where many games are hit is refused rather than rated.

    Raises:
        InsufficientInputError: When more than 10% of a season's games are dropped.
    """
    # ponytail: a possibly genuine 0-turnover box goes too (mbb 2009 and 2024-26 each have one game;
    # opponent 0 steals, and ESPN's pbp logs no turnover for that team). Not "both sides at 0": that
    # keeps wbb 2018's 0-turnover rows whose opponent logged steals. If those games ever matter, keep
    # a 0 only when the opponent's steals are 0 too, which is the one case the box does not contradict.
    zero = (pl.col("tov") <= 0.0) | (pl.col("opp_tov") <= 0.0)
    per_season = (
        paired.group_by("season")
        .agg(pl.col("game_id").n_unique().alias("games"), pl.col("game_id").filter(zero).n_unique().alias("zero"))
        .sort("season")
    )
    bad = per_season.filter(pl.col("zero") > _MAX_ZERO_TURNOVER_GAME_SHARE * pl.col("games"))
    if bad.height:
        seasons = "; ".join(f"{r['season']}: {r['zero']} of {r['games']} games" for r in bad.iter_rows(named=True))
        raise _NoTurnoversError(
            f"team boxscore carries no turnovers (under turnovers, total_turnovers or team_turnovers) in more "
            f"than {_MAX_ZERO_TURNOVER_GAME_SHARE:.0%} of a season's games ({seasons}): the possession estimate "
            "FGA - OREB + TO + 0.44*FTA would miss its turnover term (~23% of possessions) in too many games. "
            "This is ESPN's pre-2009 women's box -- the season is not ratable from these inputs."
        )
    dropped = paired.filter(zero)
    if dropped.height:
        games = dropped["game_id"].unique(maintain_order=True)
        warnings.warn(
            f"raw_game_efficiency: dropped {dropped.height} team-game row(s) from {games.len()} game(s) whose box "
            f"score has 0 turnovers under every turnover key: {games.head(10).to_list()}",
            UserWarning,
            stacklevel=3,
        )
    return paired.filter(~zero)


def _team_box_totals(team_box: pl.DataFrame) -> pl.DataFrame:
    """Normalize team IDs and box fields, then estimate possessions for each side independently."""
    # The pros' 0.44, not the college 0.475 (sportsdataverse._common.possessions): the pregame constants
    # (hfa, margin_sd, em_scale, avg_tempo, bubble_adj_em) are a fixed point fit with this engine at 0.44.
    # A refit at 0.475 (2026-11-26, tools/models/mbb_prediction/fit_pregame.py) passed its pre-registered
    # 2025-2026 pregame gate in both leagues (Brier, margin MAE and calibration slope within 2 SEs). It
    # stays at 0.44 by the owner's decision: the player WAR constants and the recruiting and transfer models
    # were fit on this engine at 0.44 and would all need refitting (their pinned gates fail on the 0.475 engine;
    # refit commit 51a86ae3e46), for a negligible forecast gain.
    ft_w = PRO_FT_POSSESSION_WEIGHT
    return team_box.select(
        id_text(team_box, "game_id"),
        id_text(team_box, "team_id"),
        pl.col("field_goals_attempted").cast(pl.Float64).alias("fga"),
        pl.col("offensive_rebounds").cast(pl.Float64).alias("orb"),
        _turnovers(team_box).alias("tov"),
        pl.col("free_throws_attempted").cast(pl.Float64).alias("fta"),
        pl.col("team_score").cast(pl.Float64).alias("pts"),
    ).with_columns((pl.col("fga") - pl.col("orb") + pl.col("tov") + ft_w * pl.col("fta")).alias("team_poss"))


def _paired_totals(box: pl.DataFrame) -> pl.DataFrame:
    """Share the mean possession count between opponents before computing efficiencies."""
    opp = box.select(
        "game_id",
        pl.col("team_id").alias("opp_team_id"),
        pl.col("team_poss").alias("opp_poss"),
        pl.col("pts").alias("opp_pts"),
        pl.col("tov").alias("opp_tov"),
    )
    return (
        box.join(opp, on="game_id")
        .filter(pl.col("team_id") != pl.col("opp_team_id"))
        .with_columns((0.5 * (pl.col("team_poss") + pl.col("opp_poss"))).alias("poss"))
    )


def _efficiency_schedule(schedule: pl.DataFrame) -> pl.DataFrame:
    """Normalize IDs, date and game context to the columns needed for efficiency."""
    return schedule.select(
        id_text(schedule, "game_id"),
        pl.col("season").cast(pl.Int64),
        as_date(pl.col("date")),
        id_text(schedule, "home_team_id"),
        id_text(schedule, "away_team_id"),
        pl.col("neutral_site").cast(pl.Boolean),
        overtime_periods(schedule),
    )


def raw_game_efficiency(
    schedule: pl.DataFrame, team_box: pl.DataFrame, *, pace_prior_poss: float | None = None
) -> pl.DataFrame:
    """Per-team, per-game possessions + raw offensive/defensive efficiency.

    Possessions use the standard box estimate averaged over both teams::

        team_poss = FGA - OREB + TO + 0.44 * FTA
        poss      = 0.5 * (team_poss + opp_poss)
        off_eff   = 100 * pts     / poss
        def_eff   = 100 * opp_pts / poss

    The opponent is derived by self-joining ``team_box`` on ``game_id`` (each game
    has exactly two team rows); home/neutral context comes from ``schedule``.

    Args:
        schedule: Frame with ``game_id, season, date, home_team_id, away_team_id,
            neutral_site`` (ids as strings or ints; cast to ``Utf8`` here), and ESPN's
            ``status_period`` and ``format_regulation_periods`` for the overtime count.
        team_box: Per-team boxscore with ``game_id, team_id,
            field_goals_attempted, offensive_rebounds, turnovers,
            free_throws_attempted, team_score``. When it also carries
            ``total_turnovers`` / ``team_turnovers`` (the loaders do), a row
            whose ``turnovers`` and ``total_turnovers`` are both 0 takes its
            count from ``team_turnovers`` -- where ESPN's 2009-2012 women's box
            files it.
        pace_prior_poss: The pace-prior fallback for a season whose box carries
            no turnovers (ESPN's women's box through 2008). When given, rows come
            from ``schedule``'s ``home_score``/``away_score`` (every completed
            game, not only the boxed ones) and ``team_box`` is not read: each
            team-game counts this many possessions, so the ratings rank teams by
            scoring margin. ``None`` (default) keeps the box estimate.

    Returns:
        One row per (game_id, team_id): ``game_id, season, date, team_id,
        opp_team_id, is_home, neutral_site, poss, off_eff, def_eff, ot_periods``.
        ``poss`` counts the whole game, overtime included, and ``ot_periods`` is 0
        when the schedule does not say. Empty input returns that schema with zero rows. Team-game rows whose
        possession estimate is non-positive (an all-zero ESPN boxscore shell)
        are dropped with a ``UserWarning`` -- their efficiency is undefined,
        and one of them poisons the whole season's fixed point. Games in which
        either team still has 0 turnovers are dropped the same way: the
        possession estimate would miss its turnover term.

    Raises:
        InsufficientInputError: When more than 10% of a season's games have 0
            turnovers under every turnover key (ESPN's pre-2009 women's box), so
            no rating built from it would be meaningful.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_loaders import load_mbb_schedule, load_mbb_team_boxscore
            from sportsdataverse.mbb.mbb_team_ratings import raw_game_efficiency
            eff = raw_game_efficiency(load_mbb_schedule([2024]), load_mbb_team_boxscore([2024]))
    """
    if pace_prior_poss is not None:
        return _schedule_efficiency(schedule, float(pace_prior_poss))
    # A season with no released boxscore asset comes back from the loader as a
    # COLUMN-LESS empty frame (e.g. WBB 2003) -- selecting game_id off it
    # raises ColumnNotFoundError instead of honoring the documented
    # empty-in/empty-out contract. Guard on emptiness AND required columns.
    if (
        schedule.height == 0
        or team_box.height == 0
        or any(c not in team_box.columns for c in _BOX_REQUIRED)
        or any(c not in schedule.columns for c in _SCHED_REQUIRED)
    ):
        return pl.DataFrame(schema=_EFF_SCHEMA)
    paired = drop_unusable_possession_rows(_paired_totals(_team_box_totals(team_box)))
    paired = paired.with_columns(
        (100.0 * pl.col("pts") / pl.col("poss")).alias("off_eff"),
        (100.0 * pl.col("opp_pts") / pl.col("poss")).alias("def_eff"),
    )
    sched = _efficiency_schedule(schedule)

    return (
        _drop_zero_turnover_games(paired.join(sched, on="game_id", how="inner"))
        .with_columns((pl.col("team_id") == pl.col("home_team_id")).alias("is_home"))
        .select(
            "game_id",
            "season",
            "date",
            "team_id",
            "opp_team_id",
            "is_home",
            "neutral_site",
            "poss",
            "off_eff",
            "def_eff",
            "ot_periods",
        )
        .sort("game_id", "team_id")
    )


def _schedule_efficiency(schedule: pl.DataFrame, poss: float) -> pl.DataFrame:
    """:func:`raw_game_efficiency` rows from the schedule's final scores at a constant ``poss`` per team-game.

    Only finished games count: ``status_type_completed`` when the schedule has it, and never a tie (a
    postponed game can sit at 0-0; a basketball game cannot end level). The box path gets this from
    its inner join with the box. ``poss`` is an assumption, not a count, so ``ot_periods`` is 0 on every row:
    there is no overtime in it to scale out.
    """
    need = (*_SCHED_REQUIRED, "home_score", "away_score")
    if schedule.height == 0 or any(c not in schedule.columns for c in need):
        return pl.DataFrame(schema=_EFF_SCHEMA)
    if "status_type_completed" in schedule.columns:
        schedule = schedule.filter(pl.col("status_type_completed").cast(pl.Boolean) == True)
    schedule = schedule.filter(pl.col("home_score").cast(pl.Float64) != pl.col("away_score").cast(pl.Float64))
    games = schedule.select(
        id_text(schedule, "game_id"),
        pl.col("season").cast(pl.Int64),
        as_date(pl.col("date")),
        id_text(schedule, "home_team_id"),
        id_text(schedule, "away_team_id"),
        pl.col("home_score").cast(pl.Float64),
        pl.col("away_score").cast(pl.Float64),
        pl.col("neutral_site").cast(pl.Boolean),
    ).filter(pl.col("home_score").is_not_null() & pl.col("away_score").is_not_null())
    sides = [
        games.select(
            "game_id",
            "season",
            "date",
            pl.col(f"{us}_team_id").alias("team_id"),
            pl.col(f"{them}_team_id").alias("opp_team_id"),
            pl.lit(us == "home").alias("is_home"),
            "neutral_site",
            pl.col(f"{us}_score").alias("pts"),
            pl.col(f"{them}_score").alias("opp_pts"),
        )
        for us, them in (("home", "away"), ("away", "home"))
    ]
    return (
        pl.concat(sides)
        .with_columns(
            pl.lit(poss).alias("poss"),
            (100.0 * pl.col("pts") / poss).alias("off_eff"),
            (100.0 * pl.col("opp_pts") / poss).alias("def_eff"),
            pl.lit(0).alias("ot_periods"),
        )
        .select(list(_EFF_SCHEMA))
        .cast(_EFF_SCHEMA)
        .sort("game_id", "team_id")
    )


_ADJ_SCHEMA = {
    "season": pl.Int64,
    "team_id": pl.Utf8,
    "adj_o": pl.Float64,
    "adj_d": pl.Float64,
    "adj_em": pl.Float64,
    "raw_o": pl.Float64,
    "raw_d": pl.Float64,
    "games": pl.Int64,
}


def _adjust_one_season(
    sub: pl.DataFrame,
    season: int,
    hfa: float,
    max_iter: int,
    tol: float,
    prior: pl.DataFrame | None = None,
    prior_weight: float = 0.0,
) -> pl.DataFrame:
    """Fixed-point opponent adjustment for one season's game-efficiency rows.

    Thin wrapper (T7.2): the fixed-point core moved verbatim to
    :func:`sportsdataverse._common.ratings.iterative_opponent_adjust`
    (``baseline=None`` reproduces this module's own data-mean average);
    only the column rename to this module's public names stays local. ``prior`` is this
    season's rows of :data:`PRIOR_SCHEMA`; with no game played yet the baseline is its
    ``prior_avg``.
    """
    pri = None
    baseline = None
    if prior is not None and prior.height:
        pri = {t: (o, d) for t, o, d in prior.select("team_id", "off_dev", "def_dev").iter_rows()}
        if sub.height == 0:
            baseline = float(prior.get_column("prior_avg")[0])
    core = iterative_opponent_adjust(
        sub,
        team_col="team_id",
        opp_col="opp_team_id",
        off_col="off_eff",
        def_col="def_eff",
        home_col="is_home",
        neutral_col="neutral_site",
        hfa=hfa,
        baseline=baseline,
        max_iter=max_iter,
        tol=tol,
        label=f"season {season}",
        prior=pri,
        prior_weight=prior_weight,
    )
    return (
        core.rename(
            {"adj_off": "adj_o", "adj_def": "adj_d", "adj_net": "adj_em", "raw_off": "raw_o", "raw_def": "raw_d"}
        )
        .with_columns(pl.lit(season, dtype=pl.Int64).alias("season"))
        .select("season", "team_id", "adj_o", "adj_d", "adj_em", "raw_o", "raw_d", "games")
    )


def adjust_efficiency(
    game_eff: pl.DataFrame,
    *,
    league: str = "mens",
    max_iter: int = 100,
    tol: float = 1e-4,
    prior: pl.DataFrame | None = None,
    prior_weight: float = 0.0,
) -> pl.DataFrame:
    """Iterative opponent-adjusted efficiency -> AdjO / AdjD / AdjEM per team-season.

    Iterative fixed point: initialize ``adj_o = raw_o`` / ``adj_d = raw_d``,
    then repeatedly recompute each team's rating from its games with the
    opponent's *current* adjusted rating and a home-court adjustment removed,
    until the largest change is below ``tol``. Ratings are computed independently
    per season (a team's opponent pool is within-season).

    The per-game offensive update is
    ``off_eff - (adj_d_opp - avg) - loc_o`` where ``loc_o`` is ``+hfa/2`` at
    home, ``-hfa/2`` away, ``0`` neutral (defense is symmetric with the opposite
    sign); ``avg`` is the league mean efficiency and ``hfa`` is the league's
    :attr:`~sportsdataverse.mbb.mbb_prediction_constants.LeagueConstants.rating_edge`.

    Args:
        game_eff: Output of :func:`raw_game_efficiency`.
        league: ``"mens"`` / ``"womens"`` -- selects the HFA constant.
        max_iter: Maximum fixed-point iterations.
        tol: Convergence tolerance on the largest rating change.
        prior: Optional preseason prior in :data:`PRIOR_SCHEMA` (:func:`preseason_prior`): each
            listed team is shrunk toward its prior as if it had played ``prior_weight`` extra
            games at that rating. A listed team with no game yet comes back at its prior
            (``games`` 0, raw rates null), and a season in ``prior`` with no game at all is
            rated from the prior alone.
        prior_weight: Pseudo-games of prior per team (0 turns the prior off).

    Returns:
        One row per (season, team_id): ``season, team_id, adj_o, adj_d, adj_em,
        raw_o, raw_d, games``. Empty input (and no prior) returns that schema with zero rows.

    Warns:
        RatingsConvergenceWarning: A season's opponent-adjustment solve stopped at its iteration cap with
            some team's ``adj_net`` still moving. Expected on a sparse early-season slate solved without a
            prior; later slates settle.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_team_ratings import adjust_efficiency, raw_game_efficiency
            ratings = adjust_efficiency(raw_game_efficiency(sched, box))
    """
    hfa = get_constants(league).rating_edge
    pri = prior if prior is not None and prior_weight > 0 and prior.height else None
    seasons = game_eff.get_column("season").unique(maintain_order=True).to_list() if game_eff.height else []
    if pri is not None:
        seasons += [s for s in pri.get_column("season").unique(maintain_order=True).to_list() if s not in seasons]
    if not seasons:
        return pl.DataFrame(schema=_ADJ_SCHEMA)
    frames = [
        _adjust_one_season(
            game_eff.filter(pl.col("season") == s),
            int(s),
            hfa,
            max_iter,
            tol,
            None if pri is None else pri.filter(pl.col("season") == s),
            prior_weight,
        )
        for s in seasons
    ]
    return pl.concat(frames)


#: A preseason prior for :func:`adjust_efficiency`, one row per (season, team): the team's
#: regressed prior-season offense / defense as deviations from the league average, and that
#: prior season's league average (the baseline before any game of the season is played).
PRIOR_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int64(),
    "team_id": pl.Utf8(),
    "off_dev": pl.Float64(),
    "def_dev": pl.Float64(),
    "prior_avg": pl.Float64(),
    "new_team": pl.Boolean(),
}


def _conference_targets(final: pl.DataFrame, prev_teams: pl.DataFrame) -> pl.DataFrame:
    """``final`` with ``t_o`` / ``t_d``: each team's conference target as a deviation from the league.

    A conference with at least ``CONFERENCE_MIN_TEAMS`` rated teams targets its mean, centered on the
    Division I mean of the adjusted ratings (not the raw game average: the two differ, and the league
    target does not carry that offset unshrunk either). Smaller conferences, teams with no
    conference and the independents get 0, the league target.
    """
    from sportsdataverse._common.team_strength import CONFERENCE_MIN_TEAMS, ESPN_INDEPENDENTS_ID

    conf_id = pl.col("conference_id").cast(pl.Utf8)
    conf = prev_teams.select("team_id", pl.when(conf_id != ESPN_INDEPENDENTS_ID).then(conf_id)).unique(
        subset="team_id", keep="first"
    )
    big = pl.col("conference_id").is_not_null() & (pl.len().over("conference_id") >= CONFERENCE_MIN_TEAMS)
    return final.join(conf, on="team_id", how="left", validate="1:1").with_columns(
        pl.when(big).then(pl.col(c).mean().over("conference_id") - pl.col(c).mean()).otherwise(0.0).alias(t)
        for c, t in (("adj_o", "t_o"), ("adj_d", "t_d"))
    )


def preseason_prior(
    prev_eff: pl.DataFrame,
    teams: pl.DataFrame,
    prev_teams: pl.DataFrame,
    *,
    league: str = "mens",
    regression: float | None = None,
    new_team_quantile: float | None = None,
    target: str | None = None,
) -> pl.DataFrame:
    """The preseason prior for one season: last season's final ratings, regressed to the mean.

    Each Division I team's prior-season final AdjO / AdjD (:func:`adjust_efficiency` over every
    game of that season, no prior of its own) is regressed toward a target by the league's fitted
    ``regression``: ``target + regression * (rating - target)``. With the ``"league"`` target the
    target is that season's league average; with ``"conference"`` it is the average of the team's
    conference last season (``prev_teams``' ``conference_id``), measured from the Division I
    average of the same ratings, when that conference had at least
    :data:`~sportsdataverse._common.team_strength.CONFERENCE_MIN_TEAMS` rated Division I
    teams, and the league average otherwise (always for the independents). So a conference as
    strong as Division I as a whole gets exactly the league target. A team that was not
    Division I last season (a program new to Division I, ``new_team``) gets the
    ``new_team_quantile`` of last season's Division I AdjEM, unregressed, split evenly between
    offense and defense; so does a returning team with no rated game last season.
    Both constants come from
    :data:`~sportsdataverse.mbb.mbb_prediction_constants.PRESEASON_PRIOR`.

    Args:
        prev_eff: :func:`raw_game_efficiency` over the prior season's played games.
        teams: This season's Division I teams (``season``, ``team_id``), e.g.
            :func:`sportsdataverse.mbb.mbb_college_season.college_teams`.
        prev_teams: The prior season's Division I teams.
        league: ``"mens"`` / ``"womens"``.
        regression: Override the fitted regression factor (the fitting script scans it).
        new_team_quantile: Override the new-team quantile.
        target: Override the fitted target, ``"league"`` or ``"conference"`` (which needs a
            ``conference_id`` column on ``prev_teams``).

    Returns:
        One row per team in ``teams`` in :data:`PRIOR_SCHEMA` (``new_team`` flags the
        default). Empty when ``prev_eff`` is empty: no prior is then applied.

    Raises:
        ValueError: ``target`` is neither ``"league"`` nor ``"conference"``, or it is
            ``"conference"`` and ``prev_teams`` has no ``conference_id``.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_team_ratings import preseason_prior, raw_game_efficiency
            prior = preseason_prior(raw_game_efficiency(prev_sched, prev_box), teams, prev_teams)
    """
    from sportsdataverse.mbb.mbb_prediction_constants import PRESEASON_PRIOR

    fitted = PRESEASON_PRIOR[league]
    tgt = fitted.target if target is None else target
    if tgt not in ("league", "conference"):
        raise ValueError(f"preseason_prior: target must be 'league' or 'conference', not {tgt!r}")
    if tgt == "conference" and "conference_id" not in prev_teams.columns:
        raise ValueError("preseason_prior: target='conference' needs a conference_id column on prev_teams")
    if prev_eff.height == 0 or teams.height == 0:
        return pl.DataFrame(schema=PRIOR_SCHEMA)
    reg = fitted.regression if regression is None else regression
    new_q = fitted.new_team_quantile if new_team_quantile is None else new_team_quantile
    avg = float(prev_eff.get_column("off_eff").mean())
    for frame in (teams, prev_teams):
        assert frame.schema["team_id"] == pl.Utf8, "team_id must be Utf8 (the ratings key)"
    final = adjust_efficiency(prev_eff, league=league).join(
        prev_teams.select("team_id").unique(), on="team_id", how="semi"
    )
    if final.height == 0:  # no prior-season Division I team is rated
        return pl.DataFrame(schema=PRIOR_SCHEMA)
    new_em = float(final.get_column("adj_em").quantile(new_q, interpolation="linear"))
    season = int(teams.get_column("season")[0])
    # the regression target per team, as a deviation from the league average (0 = the league)
    if tgt == "conference":
        final = _conference_targets(final, prev_teams)
    else:
        final = final.with_columns(t_o=pl.lit(0.0), t_d=pl.lit(0.0))
    return (
        teams.select("team_id")
        .unique()
        .join(final.select("team_id", "adj_o", "adj_d", "t_o", "t_d"), on="team_id", how="left", validate="1:1")
        .select(
            pl.lit(season, dtype=pl.Int64).alias("season"),
            "team_id",
            pl.when(pl.col("adj_o").is_null())
            .then(pl.lit(new_em / 2.0))
            .otherwise(pl.col("t_o") + reg * (pl.col("adj_o") - avg - pl.col("t_o")))
            .alias("off_dev"),
            pl.when(pl.col("adj_d").is_null())
            .then(pl.lit(-new_em / 2.0))
            .otherwise(pl.col("t_d") + reg * (pl.col("adj_d") - avg - pl.col("t_d")))
            .alias("def_dev"),
            pl.lit(avg).alias("prior_avg"),
            ~pl.col("team_id").is_in(prev_teams.get_column("team_id").to_list()).alias("new_team"),
        )
        .cast(PRIOR_SCHEMA)
        .sort("team_id")
    )


_TEMPO_SCHEMA = {"season": pl.Int64, "team_id": pl.Utf8, "adj_tempo": pl.Float64}


def _adjust_tempo_one_season(sub: pl.DataFrame, season: int, max_iter: int, tol: float) -> pl.DataFrame:
    """Fixed-point opponent-adjusted tempo for one season's game rows."""
    teams = sub["team_id"].unique(maintain_order=True).to_list()
    index = {t: i for i, t in enumerate(teams)}
    n = len(teams)
    ti = np.array([index[t] for t in sub["team_id"].to_list()], dtype=np.int64)
    oi = np.array([index[t] for t in sub["opp_team_id"].to_list()], dtype=np.int64)
    poss = sub["poss"].to_numpy().astype(float)

    counts: np.ndarray = np.bincount(ti, minlength=n).astype(float)
    raw = np.bincount(ti, weights=poss, minlength=n) / counts

    # the rows' own mean: any other anchor makes the level alternate between it and the mean on every pass,
    # and the answer depend on whether max_iter is odd
    avg = float(poss.mean())
    adj = raw.copy()
    for _ in range(max_iter):
        contrib = poss - (adj[oi] - avg)
        new = np.bincount(ti, weights=contrib, minlength=n) / counts
        delta = float(np.abs(new - adj).max())
        adj = new
        if delta < tol:
            break

    return pl.DataFrame({"season": [season] * n, "team_id": teams, "adj_tempo": adj}, schema=_TEMPO_SCHEMA)


def adjust_tempo(
    game_eff: pl.DataFrame, *, league: str = "mens", max_iter: int = 100, tol: float = 1e-4
) -> pl.DataFrame:
    """Opponent-adjusted tempo (possessions per 40 minutes, overtime scaled out) per team-season.

    Each game's possessions are scaled to 40 minutes (``poss * 40 / (40 + 5 * ot_periods)``), then go
    through the same fixed point as :func:`adjust_efficiency` under the additive model
    ``poss = tempo_i + tempo_j - avg``: a team's tempo is recovered by removing its opponents' current
    adjusted tempo. ``avg`` is the season's own mean over the games given, so the games-weighted mean of the
    result is that mean.

    Args:
        game_eff: Output of :func:`raw_game_efficiency`. Without ``ot_periods`` every game counts as 40 minutes.
        league: ``"mens"`` / ``"womens"``. Both play 40 minutes, so it changes nothing today.
        max_iter: Maximum fixed-point iterations.
        tol: Convergence tolerance on the largest tempo change.

    Returns:
        One row per (season, team_id): ``season, team_id, adj_tempo``. Empty
        input returns that schema with zero rows.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_team_ratings import adjust_tempo, raw_game_efficiency
            tempo = adjust_tempo(raw_game_efficiency(sched, box))
    """
    if game_eff.height == 0:
        return pl.DataFrame(schema=_TEMPO_SCHEMA)
    get_constants(league)  # an unknown league raises
    game_eff = regulation_possessions(game_eff, GAME_MINUTES)
    frames = [
        _adjust_tempo_one_season(sub, int(sub["season"][0]), max_iter, tol)
        for _key, sub in game_eff.group_by("season", maintain_order=True)
    ]
    return pl.concat(frames)


_RATINGS_SCHEMA = {
    "season": pl.Int64,
    "team_id": pl.Utf8,
    "adj_o": pl.Float64,
    "adj_d": pl.Float64,
    "adj_em": pl.Float64,
    "adj_tempo": pl.Float64,
    "raw_o": pl.Float64,
    "raw_d": pl.Float64,
    "games": pl.Int64,
    "rank": pl.Int64,
    "adj_em_z": pl.Float64,
    "adj_o_blend": pl.Float64,
    "adj_d_blend": pl.Float64,
    "adj_em_blend": pl.Float64,
    "rank_blend": pl.Int64,
    "prior_games": pl.Float64,
}


def load_preseason_prior(season: int, schedule: pl.DataFrame, *, league: str = "mens") -> pl.DataFrame:
    """The preseason prior for ``season`` from the previous season's released schedule and team box.

    :func:`sportsdataverse.mbb.mbb_college_season.season_prior` over the previous season's
    release, for this season's Division I teams: the prior the season sim blends in
    (:data:`~sportsdataverse.mbb.mbb_prediction_constants.PRESEASON_PRIOR`).

    Args:
        season: The season being rated.
        schedule: That season's ESPN schedule (``load_mbb_schedule`` / ``load_wbb_schedule``
            rows); its Division I teams get a prior.
        league: ``"mens"`` / ``"womens"``.

    Returns:
        :data:`PRIOR_SCHEMA` rows, empty when the previous season is not released (no prior).

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_loaders import load_mbb_schedule
            from sportsdataverse.mbb.mbb_team_ratings import load_preseason_prior
            prior = load_preseason_prior(2026, load_mbb_schedule([2026]))
    """
    from sportsdataverse.errors import SeasonNotFoundError
    from sportsdataverse.mbb.mbb_college_season import college_teams, normalize_college_schedule, season_prior

    load_schedule, load_team_box = _league_loaders(league)
    try:
        prev_sched, prev_box = load_schedule([season - 1]), load_team_box([season - 1])
    except SeasonNotFoundError:  # the season before the release floor: no prior
        return pl.DataFrame(schema=PRIOR_SCHEMA)
    if not (schedule.height and prev_sched.height and prev_box.height):
        return pl.DataFrame(schema=PRIOR_SCHEMA)
    teams = college_teams(normalize_college_schedule(schedule))
    if season - 1 in SCORE_ONLY_SEASONS[league]:
        prev = division_one_games(prev_sched)
        prev_eff = _schedule_efficiency(_normalize_schedule(prev), PACE_PRIOR_POSS)
        return preseason_prior(prev_eff, teams, college_teams(normalize_college_schedule(prev)), league=league)
    return season_prior(normalize_college_schedule(prev_sched), prev_box, teams, league=league)


def _blend_ratings(eff: pl.DataFrame, ratings: pl.DataFrame, prior: pl.DataFrame, *, league: str) -> pl.DataFrame:
    """Per (season, team): the AdjO / AdjD / AdjEM with the preseason prior, and its weight in games.

    A season with no prior rows keeps the raw ratings and ``prior_games`` 0.
    """
    from sportsdataverse.mbb.mbb_prediction_constants import PRESEASON_PRIOR

    weight = PRESEASON_PRIOR[league].weight
    frames = []
    for s in ratings.get_column("season").unique().sort().to_list():
        pri = prior.filter(pl.col("season") == s)
        if pri.height:
            rated = adjust_efficiency(eff.filter(pl.col("season") == s), league=league, prior=pri, prior_weight=weight)
        else:
            rated = ratings.filter(pl.col("season") == s)
        frames.append(
            rated.select(
                "season",
                "team_id",
                pl.col("adj_o").alias("adj_o_blend"),
                pl.col("adj_d").alias("adj_d_blend"),
                pl.col("adj_em").alias("adj_em_blend"),
                pl.lit(weight if pri.height else 0.0, dtype=pl.Float64).alias("prior_games"),
            )
        )
    return pl.concat(frames)


def _league_loaders(league: str) -> tuple[_SeasonListLoader, _SeasonListLoader]:
    """(schedule, team_box) loaders for a league -- the mens cores serve wbb too.

    The team box loader adds the finished games ESPN has no team box for (from the NCAA box, then
    :func:`_fill_missing_team_box`), so everything rated through this pair counts the same games.
    """
    if league == "womens":
        from sportsdataverse.wbb.wbb_loaders import load_wbb_player_boxscore, load_wbb_schedule, load_wbb_team_boxscore

        return load_wbb_schedule, _filled_team_box_loader(
            load_wbb_schedule, load_wbb_team_boxscore, load_wbb_player_boxscore, league=league
        )
    return load_mbb_schedule, _filled_team_box_loader(
        load_mbb_schedule, load_mbb_team_boxscore, load_mbb_player_boxscore, league=league
    )


def _filled_team_box_loader(
    load_schedule: _SeasonListLoader,
    load_team_box: _SeasonListLoader,
    load_player_box: _SeasonListLoader,
    *,
    league: str,
) -> _SeasonListLoader:
    """``load_team_box`` plus the games the NCAA box and :func:`_fill_missing_team_box` can add for the same seasons.

    The player box is read only when a finished game has no team box. A failed read raises, like the
    team box's own: a rating that quietly lost games is what this exists to prevent.
    """

    def load(seasons: list[int]) -> pl.DataFrame:
        return _filled_team_box(load_team_box(seasons), load_schedule(seasons), load_player_box, league=league)

    return load


def _filled_team_box(
    team_box: pl.DataFrame, schedule: pl.DataFrame, load_player_box: _SeasonListLoader, *, league: str
) -> pl.DataFrame:
    """``team_box`` plus the finished games of ``schedule`` (release rows) it lacks: the fill of :func:`_league_loaders`.

    For a caller that holds the frames, such as the producer of the play-by-play releases, so its ratings
    count the same games as every function that loads them.
    """
    team_box = fill_from_ncaa_box(team_box, schedule, league=league)
    missing = _finished_games_without_box(_normalize_schedule(schedule), team_box)
    for season in missing["season"].unique().sort().to_list() if missing.height else []:
        # one season at a time: a player box is ~200k rows, and only a few games of it are kept
        games = missing.filter(pl.col("season") == season)
        team_box = _fill_missing_team_box(team_box, games, load_player_box([season]))
    return team_box


_FILL_SUMS = ("field_goals_attempted", "offensive_rebounds", "turnovers", "free_throws_attempted")


def _finished_games_without_box(schedule: pl.DataFrame, team_box: pl.DataFrame) -> pl.DataFrame:
    """Two rows (one per team) for each finished game with no row in ``team_box``, with the final ``team_score``.

    Finished means ``status_type_completed`` and not level, as in :func:`_schedule_efficiency`. A season with
    no box at all returns nothing: it stays unrated rather than resting on a handful of filled games.
    """
    empty = pl.DataFrame(schema={"game_id": pl.Utf8, "team_id": pl.Utf8, "team_score": pl.Float64})
    need = (*_SCHED_REQUIRED, "home_score", "away_score", "status_type_completed")
    if team_box.height == 0 or any(c not in schedule.columns for c in need):
        return empty
    if any(c not in team_box.columns for c in (*_BOX_REQUIRED, "season")):
        return empty
    games = (
        schedule.filter(
            (pl.col("status_type_completed").cast(pl.Boolean) == True)
            & (pl.col("home_score").cast(pl.Float64) != pl.col("away_score").cast(pl.Float64))
            & pl.col("season").cast(pl.Int64).is_in(team_box["season"].cast(pl.Int64).unique().implode())
        )
        .with_columns(id_text(schedule, "game_id"))
        .join(team_box.select(id_text(team_box, "game_id")).unique(), on="game_id", how="anti")
        .unique("game_id", maintain_order=True)
    )
    return pl.concat(
        games.select(
            "game_id",
            id_text(games, f"{side}_team_id").alias("team_id"),
            pl.col(f"{side}_score").cast(pl.Float64).alias("team_score"),
            pl.col("season").cast(pl.Int64),
            as_date(pl.col("date")).alias("game_date"),
        )
        for side in ("home", "away")
    )


def _fill_missing_team_box(team_box: pl.DataFrame, missing: pl.DataFrame, player_box: pl.DataFrame) -> pl.DataFrame:
    """``team_box`` plus rows for the ``missing`` games, added up from the player box.

    A game is filled only when both teams' player points equal the final score and both have turnovers.
    ESPN's older player boxes often list the starters alone (women's 2009-2012 throughout), and those
    fail the points check. Columns the player box cannot give are null.

    Player rows leave out team rebounds and team turnovers, so a filled game counts about 1 possession
    more than its team box would have (2025: +1.0 per team men, +1.1 women). It hits both teams alike, so
    the margin barely moves. Holding out 100 boxed 2025 games at a time (12 draws) and filling them back,
    AdjEM of the teams involved is off by 0.012 on average men and 0.017 women (max 0.13), against 0.475
    and 0.497 (max 3.2) with the games left out.
    """
    if player_box.height == 0 or any(c not in player_box.columns for c in (*_FILL_SUMS, "points", "team_id")):
        return team_box
    sums = (
        player_box.with_columns(id_text(player_box, "game_id"), id_text(player_box, "team_id"))
        .group_by("game_id", "team_id")
        .agg(pl.col(c).cast(pl.Float64).sum() for c in (*_FILL_SUMS, "points"))
    )
    whole = (pl.col("points") == pl.col("team_score")) & (pl.col("turnovers") > 0)
    rows = (
        missing.join(sums, on=["game_id", "team_id"], how="left", validate="m:1")
        .filter(whole.fill_null(False).all().over("game_id"))
        .drop("points")
        .sort("game_id", "team_id")
    )
    if rows.height == 0:
        return team_box
    keep = [c for c in rows.columns if c in team_box.columns]
    return pl.concat([team_box, rows.select(pl.col(c).cast(team_box.schema[c]) for c in keep)], how="diagonal")


def _normalize_schedule(schedule: pl.DataFrame) -> pl.DataFrame:
    """Map ESPN ``load_mbb_schedule`` columns to the engine's canonical names.

    ESPN ships ``home_id`` / ``away_id`` and both a string ``date`` (with time)
    and a proper ``game_date``; the engine wants ``home_team_id`` /
    ``away_team_id`` / ``date`` (a ``Date``). Frames already using the canonical
    names (e.g. the committed fixtures) pass through unchanged.
    """
    out = schedule
    if "home_id" in out.columns and "home_team_id" not in out.columns:
        out = out.rename({"home_id": "home_team_id"})
    if "away_id" in out.columns and "away_team_id" not in out.columns:
        out = out.rename({"away_id": "away_team_id"})
    if "game_date" in out.columns:
        if "date" in out.columns:
            out = out.drop("date")
        out = out.rename({"game_date": "date"})
    return out


# What final scores alone cannot give: a tempo, or how the margin splits into offense and defense.
_NOT_FROM_SCORES = ("adj_o", "adj_d", "adj_tempo", "raw_o", "raw_d", "adj_o_blend", "adj_d_blend")


def _placed_teams(eff: pl.DataFrame, prior: pl.DataFrame) -> pl.DataFrame:
    """Whether each (season, team)'s rating is on the league's scale: ``_placed`` for the raw one, ``_placed_blend``.

    The schedule places a group of teams only through a chain of games to the rest. A team outside the season's
    largest group is rated against its own opponents alone. A preseason prior on any team of the group places all of
    it in the blend.
    """
    from sportsdataverse.mbb.mbb_adjustment_ledger import main_schedule_group

    key = ["season", "team_id"]
    teams = eff.select(key).unique(maintain_order=True)
    main = main_schedule_group(eff).select(key).unique()
    has_prior = prior.select(key).unique()
    games = eff.select(*key, "opp_team_id")
    anchored = pl.concat([main, has_prior.join(teams, on=key, how="semi")]).unique()
    while True:  # an anchored team places its opponents, and they theirs
        opponents = games.join(anchored, on=key, how="semi").select("season", team_id="opp_team_id")
        grown = pl.concat([anchored, opponents]).unique()
        if grown.height == anchored.height:
            break
        anchored = grown
    return teams.join(main.with_columns(_placed=pl.lit(True)), on=key, how="left").join(
        anchored.with_columns(_placed_blend=pl.lit(True)), on=key, how="left"
    )


def _rank_teams(
    ratings: pl.DataFrame, tempo: pl.DataFrame, blend: pl.DataFrame, placed: pl.DataFrame, scored: list[int]
) -> pl.DataFrame:
    """Rank the placed teams within each season and withhold metrics a score-only season cannot supply."""

    def rank(rating: str, on_scale: str) -> pl.Expr:
        value = pl.when(pl.col(on_scale) == True).then(pl.col(rating))
        return value.rank(method="dense", descending=True).over("season").cast(pl.Int64)

    z = (pl.col("adj_em") - pl.col("adj_em").mean().over("season")) / pl.col("adj_em").std().over("season")
    return (
        ratings.join(tempo, on=["season", "team_id"], how="left")
        .join(blend, on=["season", "team_id"], how="left", validate="1:1")
        .join(placed, on=["season", "team_id"], how="left", validate="1:1")
        .with_columns(
            rank("adj_em_blend", "_placed_blend").alias("rank_blend"),
            rank("adj_em", "_placed").alias("rank"),
            adj_em_z=z,
        )
        .with_columns(
            pl.when(pl.col("season").is_in(scored)).then(None).otherwise(pl.col(c)).alias(c) for c in _NOT_FROM_SCORES
        )
        .select(list(_RATINGS_SCHEMA))
        .sort("season", "rank", nulls_last=True)
    )


def mbb_team_ratings(
    seasons: int | list[int], *, league: str = "mens", return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Opponent-adjusted team ratings (AdjO/AdjD/AdjEM/AdjTempo) per team-season.

    Loads schedule + team boxscore for ``seasons``, computes per-game efficiency,
    runs the opponent-adjustment fixed points, and adds a per-season dense
    ``rank`` (on ``adj_em`` descending) and ``adj_em_z`` (z-score of ``adj_em``).

    A finished game with no ESPN team box is rated from the player box when both teams' player
    points add up to the final score and both have turnovers. Any other finished game without a box
    is left out, and ``games`` counts only the rated ones.

    ESPN has a women's team box for only 13% to 33% of the 2009-2016 games. Women's 2011-2016 and men's 2017
    add the Division I games from the NCAA team box (:mod:`~sportsdataverse.mbb.mbb_rating_sources`). Women's
    2009 and 2010 have no such box and are rated from the final scores of their Division I games at one pace:
    ``adj_em``, its rank and z-score and ``adj_em_blend`` are filled, and ``adj_o``, ``adj_d``, ``adj_tempo``,
    ``raw_o``, ``raw_d``, ``adj_o_blend`` and ``adj_d_blend`` are null.

    The ``_blend`` columns are the same fixed point with the season sim's preseason prior
    blended in (:func:`load_preseason_prior`): each Division I team is shrunk toward last
    season's regressed rating as if it had played ``prior_games`` extra games at it
    (:data:`~sportsdataverse.mbb.mbb_prediction_constants.PRESEASON_PRIOR`: 4 men, 3 women),
    so a team with ``g`` games is rated about ``g / (g + prior_games)`` on this season. The
    raw columns are unchanged.

    Args:
        seasons: A season (e.g. ``2024``) or list of seasons.
        league: ``"mens"`` / ``"womens"`` -- selects the constants.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per (season, team_id) with columns ``season, team_id, adj_o,
        adj_d, adj_em, adj_tempo, raw_o, raw_d, games, rank, adj_em_z``, then
        ``adj_o_blend, adj_d_blend, adj_em_blend, rank_blend`` (dense, on
        ``adj_em_blend``) and ``prior_games``. A season whose previous season is not
        released has no prior: ``prior_games`` 0 and the blend equals the raw rating.
        ``rank`` is null for a team no chain of games links to the season's largest group of teams (two small
        schools that met once), since its rating is not on the others' scale. ``rank_blend`` is null for it too,
        unless a prior in its group places it. They sort last.
        Empty input returns that schema with zero rows.

    Raises:
        InsufficientInputError: When more than 10% of a requested season's
            games have no turnovers under any turnover key (ESPN's pre-2009
            women's box schema), so its possession estimate -- and every rating
            derived from it -- would be wrong rather than merely missing.

    Warns:
        RatingsConvergenceWarning: A season's opponent-adjustment solve stopped at its iteration cap with
            some team's ``adj_net`` still moving. Expected on a sparse early-season slate solved without a
            prior; later slates settle.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_team_ratings import mbb_team_ratings
            ratings = mbb_team_ratings(2024)
            ratings.head()  # best first; an unranked team is last
    """
    seasons_list = [seasons] if isinstance(seasons, int) else list(seasons)
    load_schedule, load_team_box = _league_loaders(league)
    raw_schedule = load_schedule(seasons_list)
    schedule = _normalize_schedule(raw_schedule)
    scored = [s for s in seasons_list if s in SCORE_ONLY_SEASONS[league]]
    boxed = [s for s in seasons_list if s not in SCORE_ONLY_SEASONS[league]]
    effs = [raw_game_efficiency(schedule, load_team_box(boxed))] if boxed else []
    if scored and raw_schedule.height:
        by_score = division_one_games(raw_schedule.filter(pl.col("season").cast(pl.Int64).is_in(scored)))
        effs.append(_schedule_efficiency(_normalize_schedule(by_score), PACE_PRIOR_POSS))
    eff = pl.concat(effs) if effs else pl.DataFrame(schema=_EFF_SCHEMA)

    if eff.height == 0:
        out = pl.DataFrame(schema=_RATINGS_SCHEMA)
    else:
        ratings = adjust_efficiency(eff, league=league)
        tempo = adjust_tempo(eff, league=league)
        priors = [
            load_preseason_prior(int(s), raw_schedule.filter(pl.col("season") == s), league=league)
            for s in eff.get_column("season").unique().sort().to_list()
        ]
        prior = pl.concat(priors)
        blend = _blend_ratings(eff, ratings, prior, league=league)
        out = _rank_teams(ratings, tempo, blend, _placed_teams(eff, prior), scored)

    return out.to_pandas() if return_as_pandas else out


__all__ = [
    "PRIOR_SCHEMA",
    "adjust_efficiency",
    "adjust_tempo",
    "load_preseason_prior",
    "mbb_team_ratings",
    "preseason_prior",
    "raw_game_efficiency",
]
