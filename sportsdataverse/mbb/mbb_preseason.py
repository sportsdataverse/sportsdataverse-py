"""Every Division I team before its season: a rating, projected wins, and an 80% range for both.

The preseason prior (:func:`~sportsdataverse.mbb.mbb_college_season.season_prior`: last season's final
rating shrunk toward the mean) is built to blend into the in-season ratings, not to be read by itself:
shrunk that far, a strong women's team starts well under where it will finish.
:data:`PRESEASON_RANGE` turns it into the best guess of the season's **final** AdjEM, a line fit on past
seasons, and says how far off that guess has been. The schedule is then played out from those ratings,
each simulated season drawing every team's miss once, so a team that is better than its rating is better
in all its games.

The guess knows last season's results and the conference, and nothing about the roster: no transfer,
recruit or injury moves it.
"""

from __future__ import annotations

import datetime
from typing import Final, Literal, NamedTuple, overload

import numpy as np
import numpy.typing as _npt
import pandas as pd
import polars as pl
from scipy.stats import norm

from sportsdataverse._common.league_context import MIN_COHORT_TEAMS, attach_ranks
from sportsdataverse.mbb.mbb_college_season import (
    SeasonInputs,
    _remaining_games,
    game_noise_sd,
    load_season_inputs,
)
from sportsdataverse.mbb.mbb_prediction_constants import get_constants

__all__ = [
    "PRESEASON_OUTLOOK_SCHEMA",
    "PRESEASON_RANGE",
    "PreseasonRange",
    "mbb_preseason_outlook",
    "preseason_outlook",
]


class PreseasonRange(NamedTuple):
    """How a league's preseason prior relates to the season's final AdjEM.

    Attributes:
        intercept: With ``slope``, the final AdjEM expected of a prior: ``intercept + slope * prior``.
        slope: Above 1 where the prior is shrunk more than teams really move toward the mean.
        half_width: 80% of teams finished within this many AdjEM points of that.
        rating_sd: The standard deviation of the miss, which the simulated seasons draw.
    """

    intercept: float
    slope: float
    half_width: float
    rating_sd: float


#: Fit by ``tools/models/mbb_prediction/fit_preseason_range.py`` on the seasons to 2021 (men from 2010,
#: women from 2012, their first with a full box the season before); its numbers are in
#: ``preseason_range.json`` beside it. On 2022 to 2026, which the fit does not see, the 80% range held the
#: final rating for 77.5% of men's and 77.0% of women's teams, and the wins for 79.9% and 79.5%.
PRESEASON_RANGE: Final[dict[str, PreseasonRange]] = {
    "mens": PreseasonRange(intercept=0.198, slope=0.931, half_width=9.22, rating_sd=7.25),
    "womens": PreseasonRange(intercept=-0.040, slope=1.459, half_width=11.30, rating_sd=9.16),
}

PRESEASON_OUTLOOK_SCHEMA: Final[dict[str, pl.DataType]] = {
    "season": pl.Int64(),
    "team_id": pl.Utf8(),
    "team": pl.Utf8(),
    "conference_id": pl.Utf8(),
    "conference": pl.Utf8(),
    "opening_date": pl.Date(),
    "rating": pl.Float64(),
    "rating_lo": pl.Float64(),
    "rating_hi": pl.Float64(),
    "rating_rank": pl.Float64(),
    "rating_pct": pl.Float64(),
    "games": pl.Int64(),
    "proj_wins": pl.Float64(),
    "proj_losses": pl.Float64(),
    "wins_lo": pl.Int64(),
    "wins_hi": pl.Int64(),
    "conf_games": pl.Int64(),
    "proj_conf_wins": pl.Float64(),
    "proj_conf_losses": pl.Float64(),
}

_BATCH = 1000


def _simulated_wins(
    em: np.ndarray, sched: dict[str, np.ndarray], sd: float, league: str, n_sims: int, seed: int
) -> _npt.NDArray[np.float32]:
    """Rows follow simulation order. Columns hold total wins then conference wins in team order.

    Draw each batch's rating errors before its game outcomes to preserve seeded results.
    """
    n, h, a = em.size, sched["h"], sched["a"]
    rng, scale = np.random.default_rng(seed), get_constants(league).em_scale
    noise = game_noise_sd(np.where(h >= 0, sd, 0.0), np.where(a >= 0, sd, 0.0), league)
    inc_h, inc_a = sched["inc_h"][:, : 2 * n], sched["inc_a"][:, : 2 * n]
    if inc_h.shape != (h.size, 2 * n) or inc_a.shape != inc_h.shape:
        raise ValueError("preseason_outlook: expected total and conference win columns for each team")
    out: list[_npt.NDArray[np.float32]] = []
    for start in range(0, n_sims, _BATCH):
        b = min(_BATCH, n_sims - start)
        miss = rng.standard_normal((b, n)) * sd
        gap = np.where(h >= 0, miss[:, np.maximum(h, 0)], 0.0) - np.where(a >= 0, miss[:, np.maximum(a, 0)], 0.0)
        home_won = (rng.random((b, h.size)) < norm.cdf((sched["mu"] + scale * gap) / noise)).astype(np.float32)
        out.append(home_won @ inc_h + (1.0 - home_won) @ inc_a)
    wins: _npt.NDArray[np.float32] = np.concatenate(out, axis=0)
    return wins


def preseason_outlook(
    inputs: SeasonInputs,
    *,
    league: str = "mens",
    n_sims: int = 10000,
    seed: int = 0,
    fitted: PreseasonRange | None = None,
) -> pl.DataFrame:
    """The :func:`mbb_preseason_outlook` table from inputs already loaded.

    Args:
        inputs: :func:`~sportsdataverse.mbb.mbb_college_season.season_inputs` as of a date before the
            season, with the previous season's games as its ``prior_season``.
        league: ``"mens"`` or ``"womens"``.
        n_sims: Simulated seasons.
        seed: RNG seed.
        fitted: Instead of the league's :data:`PRESEASON_RANGE` (the fitting script passes its own).

    Returns:
        One row per Division I team in :data:`PRESEASON_OUTLOOK_SCHEMA`; zero rows without a prior.

    Raises:
        ValueError: If a game is already played as of the inputs' date.

    Example:
        Quick start::

            import datetime
            from sportsdataverse.mbb.mbb_college_season import load_season_inputs
            from sportsdataverse.mbb.mbb_preseason import preseason_outlook
            preseason_outlook(load_season_inputs(2026, as_of_date=datetime.date(2025, 11, 3)))
    """
    if inputs.played.height:
        raise ValueError(f"preseason_outlook: {inputs.played.height} games are already played as of these inputs")
    res = inputs.resume.sort("team_id")
    if res.height == 0 or res.get_column("adj_em").null_count() == res.height or inputs.remaining.height == 0:
        return pl.DataFrame(schema=PRESEASON_OUTLOOK_SCHEMA)
    fit = PRESEASON_RANGE[league] if fitted is None else fitted
    prior = res.get_column("adj_em")
    em = fit.intercept + fit.slope * prior.fill_null(prior.min()).to_numpy().astype(np.float64)
    n = em.size
    # a game that was called off stays in the release without a score: later games are played, it never will be
    played = pl.col("completed").fill_null(False) & pl.col("home_score").is_not_null()
    last = inputs.remaining.filter(played).get_column("date").max()
    games = inputs.remaining if last is None else inputs.remaining.filter(played | (pl.col("date") >= last))
    sched = _remaining_games(games, inputs.teams, res, em, np.arange(1.0, n + 1.0), league)
    wins = _simulated_wins(em, sched, fit.rating_sd, league, n_sims, seed)
    lo, hi = np.quantile(wins[:, :n], [0.1, 0.9], axis=0, method="inverted_cdf")
    mean = wins.mean(axis=0, dtype=np.float64)
    out = res.select("season", "team_id", "team", "conference_id", "conference").with_columns(
        pl.lit(inputs.schedule.get_column("date").min()).alias("opening_date"),
        pl.Series("rating", em),
        pl.Series("rating_lo", em - fit.half_width),
        pl.Series("rating_hi", em + fit.half_width),
        pl.Series("games", sched["games_left"]),
        pl.Series("proj_wins", mean[:n]),
        pl.Series("proj_losses", sched["games_left"] - mean[:n]),
        pl.Series("wins_lo", lo),
        pl.Series("wins_hi", hi),
        pl.Series("conf_games", sched["conf_left"]),
        pl.Series("proj_conf_wins", mean[n:]),
        pl.Series("proj_conf_losses", sched["conf_left"] - mean[n:]),
    )
    out = attach_ranks(out, ["rating"], min_cohort=MIN_COHORT_TEAMS, by=("season",))
    return out.select(list(PRESEASON_OUTLOOK_SCHEMA)).cast(PRESEASON_OUTLOOK_SCHEMA).sort("rating_rank", "team_id")


@overload
def mbb_preseason_outlook(
    season: int,
    *,
    league: str = "mens",
    n_sims: int = 10000,
    seed: int = 0,
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...
@overload
def mbb_preseason_outlook(
    season: int,
    *,
    league: str = "mens",
    n_sims: int = 10000,
    seed: int = 0,
    return_as_pandas: bool,
) -> pl.DataFrame | pd.DataFrame: ...
def mbb_preseason_outlook(
    season: int,
    *,
    league: str = "mens",
    n_sims: int = 10000,
    seed: int = 0,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Every Division I team before its season: rating, projected wins, and an 80% range for both.

    Loads the released ESPN schedule and team box of the season and the one before, and stands in the
    summer before: no result of the season is used, whenever this is run. The rating is the final
    AdjEM last season's results point to (:data:`PRESEASON_RANGE`); it does not know the roster. The wins
    are the regular season's, without conference tournaments, over the schedule as released, so a past
    season's holds the opponents its early tournaments turned out to bring.

    Args:
        season: Season to look ahead to, named by the year it ends (e.g. ``2027``).
        league: ``"mens"`` or ``"womens"``.
        n_sims: Simulated seasons.
        seed: RNG seed; the same arguments give the same table.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per Division I team, best rating first: ``rating`` (expected final AdjEM, points per 100
        possessions against an average team) with ``rating_lo`` / ``rating_hi`` and its rank, ``games``,
        ``proj_wins`` / ``proj_losses`` with ``wins_lo`` / ``wins_hi``, and the conference record. Each
        range is meant to hold for 8 teams in 10. Zero rows when the season before has no box scores.

    Raises:
        ValueError: If ``league`` is not ``"mens"`` or ``"womens"``.

    Example:
        Quick start::

            from sportsdataverse.mbb import mbb_preseason_outlook
            mbb_preseason_outlook(2027).head(25)

        Pipeline next step (one line)::

            mbb_preseason_outlook(2027).group_by("conference").agg(pl.col("rating").mean())

    See Also:
        * :func:`~sportsdataverse.mbb.mbb_season_sim.mbb_season_projections` -- the same question on any later day.
        * `hoopR <https://hoopR.sportsdataverse.org>`_ -- men's basketball (R)
        * `wehoop <https://wehoop.sportsdataverse.org>`_ -- women's basketball (R)
    """
    if league not in PRESEASON_RANGE:
        raise ValueError(f"league must be one of {list(PRESEASON_RANGE)}, got {league!r}")
    summer = datetime.date(season - 1, 8, 1)  # before any game of the season, so none counts as played
    inputs = load_season_inputs(season, as_of_date=summer, league=league, ineligible=(), net_method="blend")
    out = preseason_outlook(inputs, league=league, n_sims=n_sims, seed=seed)
    return out.to_pandas() if return_as_pandas else out
