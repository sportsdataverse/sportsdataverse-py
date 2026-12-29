"""College team strength (BB-D19): ``mbb.team_strength`` / ``wbb.team_strength``.

Two adjusted-rating methods, side by side:

* ``adj_off_rtg`` / ``adj_def_rtg`` / ``adj_net_rtg``: the published ``mbb_ratings`` /
  ``wbb_ratings`` (the :mod:`sportsdataverse.mbb.mbb_team_ratings` fixed point), ``adj_o`` /
  ``adj_d`` / ``adj_em`` unchanged. Strength of schedule and strength of victory use these.
* ``adj_off_rtg_ridge`` / ``adj_def_rtg_ridge`` / ``adj_net_rtg_ridge``: the NBA / WNBA
  possession ridge (:func:`sportsdataverse._common.team_strength.possession_ridge_ratings`) on the
  same stats.ncaa.org possessions that feed the rates. By default (``prior="last_season"``) each
  team shrinks toward its previous season-end rating regressed toward its conference's mean, never
  faded, at :data:`~sportsdataverse._common.team_strength.COLLEGE_RIDGE_PRIOR_LAMBDA`; ``prior=None``
  shrinks toward average at :data:`~sportsdataverse._common.team_strength.COLLEGE_RIDGE_LAMBDA`. On
  the 2024-2026 as-of holdout the prior cuts the game-margin MAE by 0.28 points men's and 0.36
  women's, most of it in the first eight weeks (``tools/fit_college_ridge_prior.py``).

Neither method replaces the other. On the 2024-2026 as-of holdout (``tools/compare_college_team_strength.py``, the ridge
without its prior)
the ridge does better in the first four weeks (clearly for women's, by 1.7 standard errors for men's);
after that the men's fixed point is better and the women's two tie. Season-end rankings agree to a
Spearman of 0.99 (men's) and 0.998 (women's).

Strength of schedule and strength of victory are averaged over ESPN's completed games, pace and the
four factors come from BB-D3's :func:`sportsdataverse.mbb.mbb_team_season_rates.mbb_team_season_rates`.
The definitions are in :mod:`sportsdataverse._common.team_strength`.

``team_id`` is the ESPN team id (Int64), as in BB-D3; the ratings release's text id is cast to
it. The ESPN schedule is read once, for BB-D3's neutral sites and for the results.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import polars as pl

from sportsdataverse._common import SeasonLoader as _SeasonLoader
from sportsdataverse._common.rate_gates import NCAA_LEVEL
from sportsdataverse._common.team_season_rates import team_season_rates
from sportsdataverse._common.team_strength import (
    COLLEGE_RIDGE_LAMBDA,
    COLLEGE_RIDGE_PRIOR_LAMBDA,
    COLLEGE_RIDGE_PRIOR_REGRESSION,
    COLLEGE_RIDGE_PRIOR_TARGET,
    ESPN_INDEPENDENTS_ID,
    GAMES_SCHEMA,
    RATINGS_SCHEMA,
    last_season_prior,
    possession_ridge_ratings,
    team_strength,
)
from sportsdataverse.mbb.mbb_college_season import college_teams, normalize_college_schedule
from sportsdataverse.mbb.mbb_loaders import load_mbb_ratings
from sportsdataverse.mbb.mbb_team_season_rates import (
    _check_league,
    _league_loaders,
    ncaa_possession_rate_rows,
    ncaa_team_box_count_rows,
)

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["mbb_team_strength"]


def _load_ratings(league: str) -> _SeasonLoader:
    """The ratings loader for ``league``: ``load_wbb_ratings`` for ``"womens"``, else ``load_mbb_ratings``."""
    if league == "womens":
        from sportsdataverse.wbb.wbb_loaders import load_wbb_ratings

        loader: _SeasonLoader = load_wbb_ratings
    else:
        loader = load_mbb_ratings
    return loader


def _ratings(released: pl.DataFrame) -> pl.DataFrame:
    """The ratings release in :data:`~sportsdataverse._common.team_strength.RATINGS_SCHEMA`."""
    return released.select(
        "season",
        "team_id",
        pl.col("adj_o").alias("adj_off_rtg"),
        pl.col("adj_d").alias("adj_def_rtg"),
        pl.col("adj_em").alias("adj_net_rtg"),
    ).cast(RATINGS_SCHEMA)


def _schedule_games(schedule: pl.DataFrame) -> pl.DataFrame:
    """Two rows per completed ESPN game: each side, its opponent and the result."""
    done = schedule.unique("game_id", keep="first", maintain_order=True).filter(
        (pl.col("status_type_completed") == True)  # noqa: E712
        & pl.col("home_score").is_not_null()
        & pl.col("away_score").is_not_null()
    )
    sides = [
        ("home_id", "away_id", pl.col("home_score") > pl.col("away_score")),
        ("away_id", "home_id", pl.col("away_score") > pl.col("home_score")),
    ]
    return pl.concat(
        [
            done.select(
                "season", "game_id", pl.col(team).alias("team_id"), pl.col(opp).alias("opp_team_id"), won.alias("won")
            ).cast(GAMES_SCHEMA)
            for team, opp, won in sides
        ]
    )


#: The first season of the ``ncaa_{mbb,wbb}_possessions`` releases: a season before it has no prior.
_FIRST_POSSESSION_SEASON = 2010
_PRIORS = (None, "last_season")


def _conference_groups(schedule: pl.DataFrame) -> pl.DataFrame:
    """``team_id`` (Int64) and ``group`` (the conference id) of one season's Division I teams.

    The independents get a null ``group``: they are no conference, however many there are.
    """
    if schedule.height == 0:
        return pl.DataFrame(schema={"team_id": pl.Int64(), "group": pl.Utf8()})
    teams = college_teams(normalize_college_schedule(schedule))
    group = pl.col("conference_id").cast(pl.Utf8)
    return teams.select(
        pl.col("team_id").cast(pl.Int64),
        pl.when(group != ESPN_INDEPENDENTS_ID).then(group).alias("group"),
    ).unique("team_id", keep="first", maintain_order=True)


def _previous_season(
    rows: pl.DataFrame, prev_season: int, league: str, schedule: pl.DataFrame | None, with_schedule: bool
) -> tuple[pl.DataFrame, pl.DataFrame | None]:
    """The possession rows of ``prev_season`` (from ``rows``, else loaded) and, when asked, its ESPN schedule."""
    prev = rows.filter(pl.col("season") == prev_season)
    if prev.height == 0 and prev_season < _FIRST_POSSESSION_SEASON:
        return prev, None
    load_possessions, _, load_schedule = _league_loaders(league)
    sched = None if schedule is None else schedule.filter(pl.col("season") == prev_season)
    if prev.height == 0 or (with_schedule and (sched is None or sched.height == 0)):
        sched = load_schedule(prev_season)
    if prev.height == 0:
        prev = ncaa_possession_rate_rows(load_possessions(prev_season), sched, league=league)
    return prev, sched


def _ridge(rows: pl.DataFrame, league: str, prior: str | None, schedule: pl.DataFrame | None = None) -> pl.DataFrame:
    """The possession ridge, one fit per season, each seeded from the season before it when ``prior`` asks.

    ``schedule`` is the ESPN schedule of ``rows``' seasons: a previous season it holds is read from
    it, any other is loaded. Its Division I conferences are the prior's regression targets when
    :data:`~sportsdataverse._common.team_strength.COLLEGE_RIDGE_PRIOR_TARGET` is ``"conference"``.
    """
    if prior is None or rows.height == 0:
        return possession_ridge_ratings(rows, lam=COLLEGE_RIDGE_LAMBDA[league])
    lam = COLLEGE_RIDGE_PRIOR_LAMBDA[league]
    by_conference = COLLEGE_RIDGE_PRIOR_TARGET[league] == "conference"
    fits = []
    for (season,), sub in rows.group_by("season", maintain_order=True):
        prev, prev_sched = _previous_season(rows, int(season) - 1, league, schedule, by_conference)
        groups = _conference_groups(prev_sched) if by_conference and prev_sched is not None else None
        seed = last_season_prior(prev, lam=lam, regression=COLLEGE_RIDGE_PRIOR_REGRESSION[league], groups=groups)
        # no previous season (before the releases start, or none published): the no-prior fit and its penalty
        fit_lam = lam if seed.height else COLLEGE_RIDGE_LAMBDA[league]
        fits.append(possession_ridge_ratings(sub, lam=fit_lam, prior=seed))
    return pl.concat(fits).sort("season", "team_id")


def mbb_team_strength(
    seasons: int | list[int],
    *,
    league: str = "mens",
    prior: str | None = "last_season",
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """College team strength: adjusted ratings, SOS, SOV, tempo and the four factors.

    One row per team and season, with two adjusted-rating methods. ``adj_*_rtg`` are the
    published college ratings (``load_mbb_ratings`` / ``load_wbb_ratings``, a fixed point on ESPN
    box scores). ``adj_*_rtg_ridge`` are the NBA / WNBA possession ridge on the stats.ncaa.org
    possessions (points per 100 against an average Division I opponent on a neutral court; home
    court fitted, neutral sites from ESPN, non-Division I opponents left out). SOS is the mean
    opponent ``adj_net_rtg`` over the team's completed ESPN games (unrated opponents left out),
    SOV the same over its wins. Bracketology and the season sims keep the fixed point.

    Args:
        seasons: A season or list of seasons, named by the year it ends (``2025`` is 2024-25).
        league: ``"mens"`` or ``"womens"`` (:func:`sportsdataverse.wbb.wbb_team_strength.wbb_team_strength`).
        prior: The ridge's prior. ``"last_season"`` (default) shrinks each team toward its previous
            season-end ridge rating regressed by
            :data:`~sportsdataverse._common.team_strength.COLLEGE_RIDGE_PRIOR_REGRESSION` toward its
            conference's mean last season (the team mean when the conference has fewer than 7 rated
            teams), instead of toward average, never faded, at
            :data:`~sportsdataverse._common.team_strength.COLLEGE_RIDGE_PRIOR_LAMBDA`
            (:func:`~sportsdataverse._common.team_strength.last_season_prior`; the previous season,
            and its schedule for the conferences, are loaded when ``seasons`` does not hold it). ``None`` shrinks toward average. The published
            college ratings (``adj_*_rtg``) take no prior either way.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per ``(season, team_id)``; ``team_id`` is the ESPN team id (Int64). ``games``,
        ``poss`` / ``opp_poss``, ``pts`` / ``opp_pts`` are the season totals from the NCAA
        possessions; ``wins`` / ``losses`` come from ESPN's completed games. The rated metrics
        are ``adj_off_rtg``, ``adj_def_rtg``, ``adj_net_rtg``, ``sos``, ``sov``,
        ``adj_off_rtg_ridge``, ``adj_def_rtg_ridge``, ``adj_net_rtg_ridge`` and the BB-D3
        rates (``off_rtg``, ``def_rtg``, ``net_rtg``, ``pace``, the four factors and the four
        against). Each has ``<m>_rank`` (1 = best; ``adj_def_rtg``, ``adj_def_rtg_ridge``,
        ``def_rtg``, ``tov_pct`` and the opponent shooting, rebounding and free-throw rates rank low first; ``sos`` ranks the
        hardest schedule first), ``<m>_pct`` (the Weibull percentile) and ``<m>_n``
        (possessions for the ratings, rated games for SOS, the clock in regulation games for
        pace, wins over rated opponents for SOV). Ranks are within the season, among teams with
        at least half the most games (which leaves out the non-D1 opponents), the BB-D3 rates'
        also behind their :data:`~sportsdataverse._common.rate_gates.TEAM_MIN_N` gate, and null
        under five teams. Empty input returns that schema with zero rows.

    Raises:
        ValueError: If ``league`` is not ``"mens"`` or ``"womens"``, or ``prior`` is not
            ``"last_season"`` or None.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_team_strength import mbb_team_strength
            strength = mbb_team_strength(2025)
            strength.sort("adj_net_rtg_rank").select("team_id", "adj_net_rtg", "sos", "sov").head()

        The two methods side by side::

            strength.select("team_id", "adj_net_rtg_rank", "adj_net_rtg_ridge_rank").head()
    """
    _check_league(league)
    if prior not in _PRIORS:
        raise ValueError(f"prior must be one of {_PRIORS}, got {prior!r}")
    load_possessions, load_team_box, load_schedule = _league_loaders(league)
    schedule = load_schedule(seasons)
    rows = ncaa_possession_rate_rows(load_possessions(seasons), schedule, league=league)
    rates = team_season_rates(
        rows, minutes_per_game=40, counts=ncaa_team_box_count_rows(load_team_box(seasons)), level=NCAA_LEVEL[league]
    )
    games = _schedule_games(schedule) if schedule.height else pl.DataFrame(schema=GAMES_SCHEMA)
    ridge = _ridge(rows, league, prior, schedule)
    out = team_strength(rates, _ratings(_load_ratings(league)(seasons)), games, ridge=ridge)
    return out.to_pandas() if return_as_pandas else out
