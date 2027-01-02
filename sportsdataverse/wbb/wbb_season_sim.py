"""Women's college basketball season / bracket Monte Carlo.

Thin shim over :mod:`sportsdataverse.mbb.mbb_season_sim` -- the samplers are
league-agnostic (margin sigma / HFA / em_scale come from
``LEAGUE_CONSTANTS["womens"]``).

Example:
    Quick start::

        from sportsdataverse.wbb.wbb_season_sim import wbb_season_sim
        odds = wbb_season_sim(ratings, remaining, n_sims=5000, seed=42)

See Also:
    * `wehoop <https://wehoop.sportsdataverse.org>`_ -- women's basketball (R)
"""

from __future__ import annotations

import datetime
from collections.abc import Iterable

import numpy as np
import pandas as pd
import polars as pl

from sportsdataverse.mbb.mbb_net_formula import NetMethod

from sportsdataverse.mbb.mbb_preseason import mbb_preseason_outlook
from sportsdataverse.mbb.mbb_season_sim import mbb_bracket_sim, mbb_season_projections, mbb_season_sim

__all__ = [
    "simulate_game",
    "wbb_bracket_sim",
    "wbb_preseason_outlook",
    "wbb_season_projections",
    "wbb_season_sim",
]


def simulate_game(home_em: float, away_em: float, neutral: bool, rng: np.random.Generator) -> bool:
    """Sample one women's game outcome (women's sigma/HFA/em_scale).

    Args:
        home_em: The home team's efficiency margin.
        away_em: The away team's efficiency margin.
        neutral: True for a neutral-site game.
        rng: The random generator to draw from.

    Returns:
        True if the home team wins the sampled game.

    Example:
        Quick start::

            import numpy as np
            from sportsdataverse.wbb.wbb_season_sim import simulate_game
            simulate_game(20.0, 5.0, False, np.random.default_rng(0))
    """
    from sportsdataverse.mbb.mbb_season_sim import simulate_game as _core

    return _core(home_em, away_em, neutral, rng, league="womens")


def wbb_season_sim(
    ratings: pl.DataFrame,
    remaining_schedule: pl.DataFrame,
    *,
    n_sims: int = 10000,
    seed: int = 0,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Women's remaining-schedule Monte Carlo.

    Delegates to :func:`sportsdataverse.mbb.mbb_season_sim.mbb_season_sim` with ``league="womens"``.

    Args:
        ratings: One row per team (``season, team_id, adj_em`` + optional
            ``conference`` / ``current_wins``).
        remaining_schedule: Games to simulate.
        n_sims: Number of simulated seasons.
        seed: RNG seed (deterministic output).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per team: ``season, team_id, exp_wins, playoff_prob,
        conf_title_prob`` -- see the mbb core for the full contract.

    Example:
        Quick start::

            from sportsdataverse.wbb import wbb_season_sim
            odds = wbb_season_sim(ratings, remaining, n_sims=5000, seed=42)
    """
    if return_as_pandas:
        return mbb_season_sim(
            ratings, remaining_schedule, n_sims=n_sims, seed=seed, league="womens", return_as_pandas=True
        )
    return mbb_season_sim(ratings, remaining_schedule, n_sims=n_sims, seed=seed, league="womens")


def wbb_bracket_sim(
    seeded_field: pl.DataFrame,
    ratings: pl.DataFrame,
    *,
    n_sims: int = 10000,
    seed: int = 0,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Women's single-elimination bracket Monte Carlo.

    Delegates to :func:`sportsdataverse.mbb.mbb_season_sim.mbb_bracket_sim` with ``league="womens"``.

    Args:
        seeded_field: Bracket-ordered rows with ``team_id`` (adjacent rows
            meet in round 1).
        ratings: One row per team (``team_id, adj_em``).
        n_sims: Number of simulated brackets.
        seed: RNG seed (deterministic output).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per field team: ``team_id, seed?, reach_r32 .. champion``
        probabilities -- see the mbb core for the full contract.

    Example:
        Quick start::

            from sportsdataverse.wbb import wbb_bracket_sim
            odds = wbb_bracket_sim(field_64, ratings, n_sims=20000, seed=42)
    """
    if return_as_pandas:
        return mbb_bracket_sim(seeded_field, ratings, n_sims=n_sims, seed=seed, league="womens", return_as_pandas=True)
    return mbb_bracket_sim(seeded_field, ratings, n_sims=n_sims, seed=seed, league="womens")


def wbb_season_projections(
    season: int,
    *,
    as_of_date: datetime.date | None = None,
    n_sims: int = 10000,
    seed: int = 0,
    ineligible: Iterable[str] | None = None,
    net_method: NetMethod = "auto",
    net_weight: float | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Women's daily ``season_sim`` table: projected W-L, conference standings, title and bid odds.

    Delegates to :func:`sportsdataverse.mbb.mbb_season_sim.mbb_season_projections` with ``league="womens"`` (WBB loaders, women's constants and quad ranges).

    Args:
        season: Season to project (e.g. ``2024``).
        as_of_date: Only use games strictly before this date; ``None`` uses every
            completed game.
        n_sims: Simulated seasons.
        seed: RNG seed (deterministic output).
        ineligible: Team ids barred from the NCAA tournament; ``None`` (default) reads the bundled list.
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
        One row per Division I team -- see the mbb core for the full contract.

    Example:
        Quick start::

            from sportsdataverse.wbb import wbb_season_projections
            odds = wbb_season_projections(2024, n_sims=2000)
    """
    if return_as_pandas:
        return mbb_season_projections(
            season,
            as_of_date=as_of_date,
            n_sims=n_sims,
            seed=seed,
            league="womens",
            ineligible=ineligible,
            net_method=net_method,
            net_weight=net_weight,
            return_as_pandas=True,
        )
    return mbb_season_projections(
        season,
        as_of_date=as_of_date,
        n_sims=n_sims,
        seed=seed,
        league="womens",
        ineligible=ineligible,
        net_method=net_method,
        net_weight=net_weight,
    )


def wbb_preseason_outlook(
    season: int, *, n_sims: int = 10000, seed: int = 0, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Every women's Division I team before its season: rating, projected wins, and an 80% range for both.

    Delegates to :func:`sportsdataverse.mbb.mbb_preseason.mbb_preseason_outlook` with ``league="womens"``.

    Args:
        season: Season to look ahead to, named by the year it ends (e.g. ``2027``).
        n_sims: Simulated seasons.
        seed: RNG seed (deterministic output).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per Division I team, best rating first -- see the mbb core for the full contract.

    Example:
        Quick start::

            from sportsdataverse.wbb import wbb_preseason_outlook
            wbb_preseason_outlook(2027).head(25)
    """
    return mbb_preseason_outlook(season, league="womens", n_sims=n_sims, seed=seed, return_as_pandas=return_as_pandas)
