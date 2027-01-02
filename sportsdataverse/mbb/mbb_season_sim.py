"""Season and bracket Monte Carlo simulators.

Phase 6 of the MBB/WBB prediction & tournament stack. Samples game outcomes
from the Phase-2 closed forms (margin ``~ Normal(exp_margin, margin_sd)``)
with a caller-seeded ``numpy.random.default_rng`` so every simulation is
deterministic and reproducible.
"""

from __future__ import annotations

import datetime
from collections.abc import Iterable
from typing import Literal, overload

import numpy as np
import pandas as pd
import polars as pl
from scipy.stats import norm

from sportsdataverse._common.ratings import align_team_ids
from sportsdataverse.mbb.mbb_game_predict import predict_margin
from sportsdataverse.mbb.mbb_ncaa_tournament import _knockout, tournament_field_size
from sportsdataverse.mbb.mbb_net_formula import NetMethod
from sportsdataverse.mbb.mbb_prediction_constants import get_constants

__all__ = [
    "mbb_bracket_sim",
    "mbb_season_projections",
    "mbb_season_sim",
    "simulate_game",
]


def simulate_game(
    home_em: float,
    away_em: float,
    neutral: bool,
    rng: np.random.Generator,
    *,
    league: str = "mens",
) -> bool:
    """Sample one game outcome: margin ``~ Normal(exp_margin, margin_sd)``.

    Args:
        home_em: Home team's adjusted efficiency margin.
        away_em: Away team's adjusted efficiency margin.
        neutral: True for a neutral-site game.
        rng: A seeded ``numpy.random.Generator`` (caller owns determinism).
        league: ``"mens"`` or ``"womens"``.

    Returns:
        True if the home team wins the sampled game.

    Example:
        Quick start::

            import numpy as np
            from sportsdataverse.mbb.mbb_season_sim import simulate_game
            simulate_game(20.0, 5.0, False, np.random.default_rng(0))
    """
    exp = predict_margin(home_em, away_em, neutral, league=league)
    return bool(rng.normal(exp, get_constants(league).margin_sd) > 0.0)


def _win_matrix(
    p_home: np.ndarray,
    home_idx: np.ndarray,
    away_idx: np.ndarray,
    n_teams: int,
    n_sims: int,
    rng: np.random.Generator,
) -> np.ndarray:
    """(n_sims, n_teams) win counts from independent Bernoulli(p_home) draws."""
    home_wins = rng.random((n_sims, len(p_home))) < p_home  # margin>0 <=> U < Phi(exp/sd)
    wins: np.ndarray = np.zeros((n_sims, n_teams), dtype=np.int64)
    for g in range(len(p_home)):
        wins[:, home_idx[g]] += home_wins[:, g]
        wins[:, away_idx[g]] += ~home_wins[:, g]
    return wins


@overload
def mbb_season_sim(
    ratings: pl.DataFrame,
    remaining_schedule: pl.DataFrame,
    *,
    n_sims: int = 10000,
    seed: int = 0,
    league: str = "mens",
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...


@overload
def mbb_season_sim(
    ratings: pl.DataFrame,
    remaining_schedule: pl.DataFrame,
    *,
    n_sims: int = 10000,
    seed: int = 0,
    league: str = "mens",
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


def mbb_season_sim(
    ratings: pl.DataFrame,
    remaining_schedule: pl.DataFrame,
    *,
    n_sims: int = 10000,
    seed: int = 0,
    league: str = "mens",
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Monte Carlo the remaining schedule: expected wins + title odds.

    Args:
        ratings: One row per team: ``season, team_id, adj_em`` and optionally
            ``conference`` (enables ``conf_title_prob``) and ``current_wins``
            (added to the simulated remaining wins).
        remaining_schedule: Games to simulate: ``home_team_id, away_team_id,
            neutral_site`` (ESPN's ``home_id`` / ``away_id`` are accepted; the team ids are
            cast to the dtype of ``ratings['team_id']``).
        n_sims: Number of simulated seasons.
        seed: Seed for ``numpy.random.default_rng`` (deterministic output).
        league: ``"mens"`` or ``"womens"``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per team: ``season, team_id, exp_wins`` (mean simulated total
        wins), ``playoff_prob`` (share of sims finishing in the top win
        totals, as many as the season's NCAA field takes: 68, 76 from 2027 -- a proxy,
        ties broken by ``adj_em``) and
        ``conf_title_prob`` (share of sims with the most wins among conference
        members; ties count for every tied team; null without a
        ``conference`` column).

    Raises:
        KeyError: If a scheduled team is missing from ``ratings`` -- every
            ``home_team_id`` / ``away_team_id`` must have a ratings row.
        ValueError: If a team id is null, or has no safe cast to ``ratings['team_id']``'s
            dtype.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_season_sim import mbb_season_sim
            odds = mbb_season_sim(ratings, remaining, n_sims=5000, seed=42)
    """
    c = get_constants(league)
    teams = ratings.get_column("team_id").to_list()
    index = {t: i for i, t in enumerate(teams)}
    em = ratings.get_column("adj_em").to_numpy()

    sched = align_team_ids(remaining_schedule, ratings, label="mbb_season_sim")
    if sched.select(pl.col("home_team_id", "away_team_id").null_count()).sum_horizontal().item():
        raise ValueError("mbb_season_sim: remaining_schedule has a null team id (an unfilled slot): drop those games")
    unrated = sorted(
        set(sched.get_column("home_team_id").to_list() + sched.get_column("away_team_id").to_list()) - set(index)
    )
    if unrated:  # e.g. a non-Division I opponent the ratings do not carry: drop those games first
        raise KeyError(f"mbb_season_sim: {len(unrated)} scheduled team(s) have no ratings row, e.g. {unrated[:5]}")
    home_idx = np.array([index[t] for t in sched.get_column("home_team_id").to_list()])
    away_idx = np.array([index[t] for t in sched.get_column("away_team_id").to_list()])
    neutral = sched.get_column("neutral_site").cast(pl.Boolean).to_numpy()
    exp_margin = c.em_scale * (em[home_idx] - em[away_idx]) + c.hfa * (~neutral)
    p_home = norm.cdf(exp_margin / c.margin_sd)

    rng = np.random.default_rng(seed)
    wins = _win_matrix(p_home, home_idx, away_idx, len(teams), n_sims, rng)
    if "current_wins" in ratings.columns:
        wins = wins + ratings.get_column("current_wins").cast(pl.Int64).to_numpy()[None, :]

    # playoff proxy: the top win totals, as many as the field takes, per sim; adj_em breaks ties
    order_key = wins.astype(np.float64) + (em - em.min())[None, :] / (np.ptp(em) + 1.0) * 0.5
    size = tournament_field_size(int(ratings.get_column("season")[0]), league) if teams else 0
    if len(teams) <= size:
        playoff = np.ones(len(teams))
    else:
        cut = np.partition(order_key, -size, axis=1)[:, -size]
        playoff = (order_key >= cut[:, None]).mean(axis=0)

    out = pl.DataFrame(
        {
            "season": ratings.get_column("season"),
            "team_id": ratings.get_column("team_id"),
            "exp_wins": wins.mean(axis=0),
            "playoff_prob": playoff,
        }
    )
    if "conference" in ratings.columns:
        conf = ratings.get_column("conference").to_list()
        conf_title = np.zeros(len(teams))
        for cname in set(conf):
            members = [i for i, x in enumerate(conf) if x == cname]
            best = wins[:, members].max(axis=1)
            for i in members:
                conf_title[i] = (wins[:, i] == best).mean()
        out = out.with_columns(pl.Series("conf_title_prob", conf_title, dtype=pl.Float64))
    else:
        out = out.with_columns(pl.lit(None, dtype=pl.Float64).alias("conf_title_prob"))
    result = out.select("season", "team_id", "exp_wins", "playoff_prob", "conf_title_prob")
    return result.to_pandas() if return_as_pandas else result


_ROUND_COLS = ["reach_r32", "reach_s16", "reach_e8", "reach_f4", "reach_final", "champion"]


@overload
def mbb_bracket_sim(
    seeded_field: pl.DataFrame,
    ratings: pl.DataFrame,
    *,
    n_sims: int = 10000,
    seed: int = 0,
    league: str = "mens",
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...


@overload
def mbb_bracket_sim(
    seeded_field: pl.DataFrame,
    ratings: pl.DataFrame,
    *,
    n_sims: int = 10000,
    seed: int = 0,
    league: str = "mens",
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


def mbb_bracket_sim(
    seeded_field: pl.DataFrame,
    ratings: pl.DataFrame,
    *,
    n_sims: int = 10000,
    seed: int = 0,
    league: str = "mens",
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Single-elimination Monte Carlo over a bracket-ordered field.

    Rows of ``seeded_field`` are bracket slots: adjacent rows meet in round 1
    and winners of adjacent games meet next round (the standard fold). All
    games are neutral-site. Round columns are named from the END of a 64-team
    bracket (``champion`` back to ``reach_r32``); with a smaller field the
    early columns are 1.0 for everyone (trivially reached).

    Args:
        seeded_field: Bracket-ordered rows with ``team_id`` (and typically
            ``seed`` for reference).
        ratings: One row per team: ``team_id, adj_em``.
        n_sims: Number of simulated brackets.
        seed: Seed for ``numpy.random.default_rng``.
        league: ``"mens"`` or ``"womens"``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per field team: ``team_id, seed?, reach_r32, reach_s16,
        reach_e8, reach_f4, reach_final, champion`` (probabilities).

    Raises:
        ValueError: If the field size is not a power of two.
        KeyError: If a field team is missing from ``ratings``.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_season_sim import mbb_bracket_sim
            odds = mbb_bracket_sim(field_64, ratings, n_sims=20000, seed=42)
    """
    n = seeded_field.height
    if n & (n - 1) != 0 or n < 2:
        raise ValueError(f"bracket field size must be a power of two, got {n}")
    margin_sd = get_constants(league).margin_sd
    seeded_field = align_team_ids(seeded_field, ratings, label="mbb_bracket_sim", cols=("team_id",))
    em_map = dict(zip(ratings.get_column("team_id").to_list(), ratings.get_column("adj_em").to_list(), strict=True))
    slots = seeded_field.get_column("team_id").to_list()
    em = np.array([em_map[t] for t in slots])

    n_rounds = int(np.log2(n))
    rng = np.random.default_rng(seed)
    reach = np.zeros((n_rounds, n), dtype=np.int64)  # [round, team] survivors AFTER each round
    slots_alive = np.tile(np.arange(n), (n_sims, 1))  # slot indices of surviving teams
    for r, alive in enumerate(_knockout(slots_alive, em, lambda a, b: margin_sd, rng, league)):
        np.add.at(reach[r], alive.ravel(), 1)

    probs = reach / n_sims  # row r = P(surviving round r)
    out = seeded_field.select([col for col in ("team_id", "seed") if col in seeded_field.columns])
    for i, col in enumerate(reversed(_ROUND_COLS)):  # champion, reach_final, ...
        r = n_rounds - 1 - i
        vals = probs[r] if r >= 0 else np.ones(n)
        out = out.with_columns(pl.Series(col, vals, dtype=pl.Float64))
    result = out.select(*[col for col in ("team_id", "seed") if col in out.columns], *_ROUND_COLS)
    return result.to_pandas() if return_as_pandas else result


@overload
def mbb_season_projections(
    season: int,
    *,
    as_of_date: datetime.date | None = None,
    n_sims: int = 10000,
    seed: int = 0,
    league: str = "mens",
    ineligible: Iterable[str] | None = None,
    net_method: NetMethod = "auto",
    net_weight: float | None = None,
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...


@overload
def mbb_season_projections(
    season: int,
    *,
    as_of_date: datetime.date | None = None,
    n_sims: int = 10000,
    seed: int = 0,
    league: str = "mens",
    ineligible: Iterable[str] | None = None,
    net_method: NetMethod = "auto",
    net_weight: float | None = None,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


def mbb_season_projections(
    season: int,
    *,
    as_of_date: datetime.date | None = None,
    n_sims: int = 10000,
    seed: int = 0,
    league: str = "mens",
    ineligible: Iterable[str] | None = None,
    net_method: NetMethod = "auto",
    net_weight: float | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """The daily ``season_sim`` table: projected W-L, conference standings, title and bid odds.

    Loads the released ESPN schedule and team box, rates every team on the games strictly
    before ``as_of_date``, and runs
    :func:`~sportsdataverse.mbb.mbb_college_season.simulate_season`: the remaining regular
    season, the regular-season conference titles, every unfinished conference tournament
    (the auto-bid), and the season's field and its seeds, ``n_sims`` times from
    ``numpy.random.default_rng(seed)``. The same arguments give the same table.

    Args:
        season: Season to project (e.g. ``2024``).
        as_of_date: Only use games strictly before this date; ``None`` uses every completed
            game (today's table).
        n_sims: Simulated seasons.
        seed: RNG seed.
        league: ``"mens"`` or ``"womens"``.
        ineligible: Team ids barred from the NCAA tournament (no bid; see
            :func:`~sportsdataverse.mbb.mbb_bracketology.mbb_bracketology`). ``None`` (default)
            reads the bundled list.
        net_method: How the NET estimate (and so the quads) is made. ``"auto"`` (default) uses
            the early-season blend before December 1 of the season and the NCAA's formula from
            December 1 on; men's seasons before 2024 and women's before 2021 always use the blend. ``"blend"`` or ``"formula"`` forces one
            on any date and raises if it cannot run. ``"blend"`` gives the numbers this
            function returned before the formula existed. The result's ``net_method`` column
            says which was used. On the day ``"auto"`` switches, ranks move about 15 places on
            average. See :func:`~sportsdataverse.mbb.mbb_college_season.net_estimate`.
        net_weight: Your own weight for the formula, in place of the bundled one
            (:func:`~sportsdataverse.mbb.mbb_net_formula.fit_net_formula_weight` fits one from an
            official ranking). Refused with ``"blend"``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per Division I team: current and projected overall and conference W-L, the
        projected conference standing (``proj_conf_win_pct_rank``, 1 best within the
        conference), ``reg_season_title_prob`` (co-champions count), ``conf_tourney_title_prob``,
        ``auto_bid_prob`` (the champion's, or the runner-up's when the champion is ineligible),
        ``at_large_prob``, ``bid_prob``, ``seed_mean`` (over sims with a
        bid), ``seed_1_prob`` .. ``seed_16_prob``, and the chance to reach each NCAA tournament
        round, ``reach_s16_prob`` .. ``reach_final_prob`` and ``champion_prob`` (each sim's field
        plays its opening games and the 64-team bracket, seeded on the S-curve). The last
        column, ``net_method``, names the method behind the résumé the simulation starts from.

    Example:
        Quick start::

            import datetime
            from sportsdataverse.mbb import mbb_season_projections
            odds = mbb_season_projections(2024, as_of_date=datetime.date(2024, 2, 1), n_sims=2000)

        Pipeline next step (one line)::

            odds.sort("bid_prob", descending=True).head(76)

    See Also:
        * `hoopR <https://hoopR.sportsdataverse.org>`_ -- men's basketball (R)
        * `wehoop <https://wehoop.sportsdataverse.org>`_ -- women's basketball (R)
    """
    from sportsdataverse.mbb.mbb_college_season import load_season_inputs, simulate_season

    inp = load_season_inputs(
        season,
        as_of_date=as_of_date,
        league=league,
        ineligible=ineligible,
        net_method=net_method,
        net_weight=net_weight,
    )
    out = simulate_season(inp.played, inp.remaining, inp.teams, inp.resume, league=league, n_sims=n_sims, seed=seed)
    return out.to_pandas() if return_as_pandas else out
