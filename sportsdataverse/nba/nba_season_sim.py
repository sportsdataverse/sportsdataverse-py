"""NBA / WNBA remaining-schedule season sim (BB-D18): projected W-L, seeds, playoffs, lottery.

A seeded Monte Carlo over the games not played yet. Each simulated season is ranked with the
league's tiebreakers, runs the NBA play-in, and draws the draft lottery
(:mod:`sportsdataverse.nba.nba_season_rules`).

**The game model** (:func:`as_of_game_model`). BB-D19's possession ridge
(:func:`sportsdataverse._common.team_strength.possession_ridge_ratings`) fit on the games played
before the as-of date, at this module's own penalty. The expected home margin of a game is
``(net_home - net_away + 2 * hfa) * poss / 100``: the ridge's adjusted net ratings, its home term
(per 100, applied to both offenses), and the as-of mean possessions per team-game. The home
team wins when ``margin + noise > 0``; the noise is normal with the as-of probit scale
``margin_sd``. Both constants are in :data:`SIM_CONSTANTS`, chosen on an as-of-date holdout.

**The preseason prior** (:func:`preseason_prior`). The ridge shrinks each team toward last
season's final rating times a fitted regression factor (:data:`PRIOR_CONSTANTS`) instead of
toward average, with the penalty as the prior's weight, so the prior fades as possessions come
in. Before the first game the ratings are the prior and the home term, possessions and variance
are last season's. An expansion team starts at last season's bottom-quartile net rating. The home
term is shrunk the same way, toward last season's with a fitted pseudo-count of possessions
(:data:`HFA_PSEUDO_POSS`), so a few games cannot swing it. With no prior, or after a season with no
home games (the 2020 bubbles), there is nothing as-of to shrink toward and the home term is free.

**Rating uncertainty.** A team's rating error is shared by all its remaining games, so the sim
draws one shift per team per simulated season from the ridge posterior,
``N(0, s2 / (n_off + lam) + s2 / (n_def + lam))`` (``s2`` the variance of points per 100 per
possession, ``n`` the team's possessions so far), and shrinks the per-game noise so the variance
of each game's margin stays ``margin_sd ** 2``. The marginal game probabilities are unchanged;
the season totals get the spread a fixed rating would understate.

**Monte Carlo error.** ``n_sims`` simulated seasons (default 10,000) from ``numpy``'s PCG64
seeded by ``seed``, so a call is reproducible. A probability's standard error is
``sqrt(p (1 - p) / n_sims)``, at most 0.005 at 10,000; ``p_playoffs_se`` and ``proj_wins_se``
report it per team.

**The NBA Cup and the 82** (BB-D30, :mod:`sportsdataverse.nba.nba_cup`). Until December the
release lists the Cup knockout games with TBD teams, so each team has 80 known games. While it
does, :func:`nba_season_sim` simulates the Cup inside each season: the remaining Group Play games
are the season's own draws, the Cup tiebreakers pick the eight, and the knockout's regular-season
games are played against real simulated opponents: the quarterfinals and semifinals (the final
does not count toward the 82), a game between each conference's two losing quarterfinalists, and
the 22 games of the teams out of the knockout. They count like any game, head-to-head included.
A slot the release already fills is not added again. Any game a team still lacks to reach
:data:`NBA_SEASON_GAMES` (the Cup schedule unavailable, or a state the Cup does not cover) is
played against a league-average opponent at a neutral site, counting in its record only.

**Rest and travel** (BB-D23, :mod:`sportsdataverse.nba.nba_rest_travel`). Each scheduled game's
expected margin gets the fitted effect of the two teams' rest, back-to-backs, three-in-fours,
travel and time zones crossed, read off the schedule (``margin_adj``). NBA only: the WNBA fit did
not pass its held-out gate, so WNBA games get none. The play-in, the Cup knockout and the
league-average fill games are not on the schedule and get none.

**Not modeled:** injuries and roster moves; the playoffs past the play-in; offseason roster
moves beyond what last season's rating and the regression factor carry. The league's injury report
(``load_nba_stats_injury_report``) covers about the next day's games, so it would touch only the
start of a projection that runs weeks; long absences need a model of how long players stay out and
player ratings to turn them into team margin. If it is added, its as-of key is the report's time.
"""

from __future__ import annotations

import datetime as dt
import warnings
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal, TypedDict, overload

import numpy as np
import polars as pl

from sportsdataverse._common.team_strength import possession_ridge_ratings
from sportsdataverse.errors import SeasonNotFoundError
from sportsdataverse.nba import nba_neutral_site
from sportsdataverse.nba.nba_cup import CUP_FIRST_SEASON, CupDraws, CupInputs, simulate_cup_draws
from sportsdataverse.nba.nba_rest_travel import REST_TRAVEL_CONSTANTS, game_rest_travel, rest_travel_margin
from sportsdataverse.nba.nba_season_rules import (
    NBA_LOTTERY_DRAWS,
    WNBA_LOTTERY_DRAWS,
    WNBA_PLAYOFF_TEAMS,
    Season,
    draw_picks,
    lottery_chances,
    lottery_slots,
    results_arrays,
    team_labels,
)
from sportsdataverse.nba.nba_team_season_rates import _league_loaders, nba_possession_rate_rows

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["nba_season_sim"]

#: league_id -> (ridge penalty, probit margin sd in points). Chosen by the as-of-date holdout in
#: ``tools/fit_pro_season_ratings.py`` (2026-11-03): weekly cutoffs from day 14, the ratings
#: through each cutoff scoring every later regular-season game; the penalty and sd minimize
#: pooled log loss on the TRAIN seasons, the HOLDOUT seasons are scored once.
#:
#: * NBA, train 2018 2019 2022 2023, holdout 2024-2026 (41,042 game-cutoffs, 3,376 games): the
#:   ridge at 800 with sd 13.3 scores log loss 0.61673 / Brier 0.21434, against the existing
#:   ``nba_team_ratings`` box fixed point through ``nba_predict_games`` at 0.61891 / 0.21508
#:   (its sd refit to 18.7 on train) and 0.61927 / 0.21514 as shipped (sd 14.504). Paired:
#:   -0.00218 +- 0.00102 log loss (SE clustered by game). The BB-D19 descriptive penalty, 1600,
#:   scores 0.61895.
#: * WNBA, train 2018 2019 2021, holdout 2024 2025 (3,920 game-cutoffs, 461 games; 2022, 2023
#:   and 2026 stay reserved by the 2026-11-02 sim-vs-market spec): the ridge at 200 with sd 13.3
#:   scores 0.63241 / 0.21993, the box fixed point 0.63369 / 0.22015 refit and 0.64671 / 0.22318
#:   as shipped. Paired: -0.00129 +- 0.00252 against the refit box (a tie), -0.0143 +- 0.0055
#:   against it as shipped. BB-D19's 800 scores 0.63204 on holdout but 0.61162 vs 0.60698 on train.
SIM_CONSTANTS: dict[str, tuple[float, float]] = {"00": (800.0, 13.3), "10": (200.0, 13.3)}

#: league_id -> (regression factor, new-team quantile) of the preseason prior
#: (:func:`preseason_prior`): the ridge shrinks toward last season's final ratings times the
#: factor, with the :data:`SIM_CONSTANTS` penalty as the prior's weight (800 / 200 possessions on
#: each side, about 8 / 2.5 games). Fit by ``tools/fit_preseason_prior.py`` (2026-11-03): weekly
#: cutoffs from the first game (week 0 = preseason), the ratings through each cutoff scoring every
#: later regular-season game; the factor minimizes TRAIN log loss on a 0.1 grid at the shipped
#: penalty and sd, the HOLDOUT seasons are scored once (paired SE clustered by game).
#:
#: * NBA, train 2018 2019 2022 2023, holdout 2024-2026: factor 0.8 (train 0.64915 -> 0.64184).
#:   Holdout weeks 0-6 log loss 0.64468 -> 0.63434 (-0.01034 +- 0.00247; week 0 0.69315 ->
#:   0.65791), the whole season 0.62559 -> 0.62081 (-0.00478 +- 0.00158).
#: * WNBA, train 2018 2019 2021, holdout 2024 2025: factor 0.6 (train 0.62904 -> 0.62283).
#:   Holdout weeks 0-6 0.65745 -> 0.65512 (-0.00233 +- 0.00400, a tie on 526 games), the season
#:   0.64141 -> 0.63920 (-0.00221 +- 0.00279).
#: * Also scanned: the penalty and sd chosen jointly with the factor on train (NBA 0.7 / 3200 /
#:   11.7, WNBA 0.8 / 200 / 15.5). The NBA joint pick loses on the holdout after week 1 (whole
#:   season +0.00218 +- 0.00242), so the shipped fit keeps the BB-D18 penalty and sd, which that
#:   holdout validated mid-season. This was decided after seeing the holdout.
#: * The new-team quantile is not fit: no train season has an expansion team. 0.25 (last
#:   season's bottom-quartile net rating) is a stated default; the 2025 Valkyries are its only
#:   holdout case.
PRIOR_CONSTANTS: dict[str, tuple[float, float]] = {"00": (0.8, 0.25), "10": (0.6, 0.25)}

#: league_id -> pseudo-count, in non-neutral possessions, of the as-of home term
#: (:func:`as_of_game_model`): the ridge shrinks its home term toward last season's
#: (``PreseasonPrior.hfa``) with that many possessions of prior weight. No prior, or a prior season
#: with no home games: no shrink (no as-of target). Fit by ``tools/fit_pro_hfa_shrink.py``
#: (2026-11-17): every regular-season game of the TRAIN seasons rated as of its date (BB-D25's
#: path), the pseudo-count minimizing pooled log loss on a doubling grid. The report is
#: ``tests/fixtures/nba_prediction/hfa_shrink_<lg>.json``; the BB-D25 holdout
#: (``tools/models/nba_prediction/wp_model_cards.py``) scored the frozen values once.
#:
#: * NBA, train 2018 2019 2022 2023 (4,920 games): 80,000 possessions (about 400 games; a season
#:   has about 245,000). Train log loss 0.63307 -> 0.63147 (paired -0.00160 +- 0.00085, SE
#:   clustered by game), the first 28 days 0.65611 -> 0.64787; the as-of term ranged -1.4 to 6.7
#:   per 100 unshrunk, 0.5 to 1.6 shrunk. BB-D25 holdout 2024-2026, rated prior: log loss
#:   0.61291 -> 0.60910, Brier 0.21236 -> 0.21082 (paired -0.00381 +- 0.00110, 3,960 games).
#: * WNBA, train 2018 2019 2021 (599 games; 2021 follows the 2020 bubble, so it is unshrunk at every
#:   pseudo-count): 10,000 possessions (about 60 games; a season has about 35,000). Train log loss
#:   0.62538 -> 0.62209 (-0.00329 +- 0.00438, a tie on 599 games), the first 28 days 0.65442 ->
#:   0.64509. BB-D25 holdout 2024 2025: log loss 0.62335 -> 0.61495, Brier 0.21727 -> 0.21353
#:   (-0.00846 +- 0.00307, 572 games).
#: * "Before" on the holdout is the unshrunk model re-run on the same rows (2026-11-18); the cards
#:   before this change scored WNBA at 0.62348 on rows since republished.
#: * The target (last season's term) was checked on train after the holdout was first scored:
#:   leave-one-season-out, a league-mean target scores worse (NBA 0.63162, WNBA 0.62275 against
#:   0.63147 / 0.62156 at that cut's picks), so the target was kept. A first cut shrank the no-prior
#:   and post-bubble cases toward a league mean of the train seasons; review found that leaked a
#:   season's own result (WNBA 2021) and later seasons into earlier ones, and it was dropped.
HFA_PSEUDO_POSS: dict[str, float] = {"00": 80000.0, "10": 10000.0}

#: league_id -> pseudo-count, in possessions per side, of the preseason prior's miss in the season
#: draw's rating sd (:func:`as_of_game_model`). The as-of net rating shrinks toward the prior at the
#: :data:`SIM_CONSTANTS` penalty ``lam``, so its error variance per side after ``n`` possessions is
#: ``(lam / (n + lam))**2 * s2 / k + n * s2 / (n + lam)**2``: the prior's own miss (variance
#: ``s2 / k``) carried at the weight the ridge leaves it, plus the sampling noise of ``n``
#: possessions. ``k = lam`` gives the posterior ``s2 / (n + lam)`` exactly, the form shipped before;
#: a league whose ``k`` failed its gate keeps ``k = lam``.
#:
#: * Fit by ``tools/fit_pro_rating_sd.py`` on the SIM_CONSTANTS train seasons (NBA 2018 2019 2022
#:   2023, WNBA 2018 2019 2021): per returning team the final rating minus the prior, its own
#:   sampling variance taken out, the within-season centering undone. NBA 2,950 (preseason net sd
#:   3.06 per 100 against 5.94 at ``k = lam``), WNBA 1,060 (4.95 against 11.4 before the sim's cap,
#:   about 10.4 after it, which binds at ``k = lam``). Re-run 2026-11-26:
#:   the same values; the reports are ``tests/fixtures/nba_prediction/prior_miss_<lg>.json``.
#: * Gate, pre-registered (the thresholds below were fixed before the run)
#:   and run once, 2026-11-26, 10,000 sims, on seasons no coverage run had scored
#:   (``tools/models/lifecycle/coverage.py --seasons``): the 80% win band within
#:   ``max(0.05, 2 SE)`` of its mass (SE clustered by season) at the preseason and in-season cutoffs,
#:   and the no-op check passing.
#: * WNBA, 1998 1999 2003-2009 (2000-2002 have 16 teams, more than the seeding table holds): PASS,
#:   shipped. Preseason 0.845 against a mass of 0.839 (SE 0.042), in-season 0.871 against 0.844
#:   (SE 0.039), the draw widening the preseason band 1.60x. At ``k = lam`` the same seasons cover
#:   0.991 against 0.825 preseason.
#: * NBA, 1998 2000-2009: FAIL at the preseason, so the NBA keeps ``k = lam``. Preseason 0.704
#:   against 0.823 (SE 0.023, tolerance 0.05): too narrow, where ``k = lam`` is too wide (0.929
#:   against 0.815). In-season passed, 0.790 against 0.827. Not retuned; these seasons are spent for
#:   this question.
#: * An expansion team (``new_team``) keeps ``k = lam`` in both leagues (:func:`_team_k_miss`): the
#:   fit left them out, since their prior is a quantile default. Set after the gate, on review; the
#:   gate's ``shift`` arm had applied ``k`` to them too (5 of its 116 WNBA team-seasons), which this
#:   only widens.
PRIOR_MISS_POSS: dict[str, float] = {"00": SIM_CONSTANTS["00"][0], "10": 1060.0}

_SEEDS = 15

#: NBA regular-season games per team. Until December the release lists the NBA Cup knockout games
#: with TBD teams; :func:`nba_season_sim` then simulates each team's missing games
#: (:func:`simulate_pro_season`'s ``season_games``). The Cup final does not count in the standings.
NBA_SEASON_GAMES = 82

#: :func:`simulate_pro_season` / :func:`nba_season_sim` output, one row per team.
SIM_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int64(),
    "as_of_date": pl.Date(),
    "team_id": pl.Int64(),
    "conference": pl.Utf8(),
    "division": pl.Utf8(),
    "wins": pl.Int64(),
    "losses": pl.Int64(),
    "games_remaining": pl.Int64(),
    "adj_net_rtg": pl.Float64(),
    "adj_net_rtg_sd": pl.Float64(),
    "proj_wins": pl.Float64(),
    "proj_losses": pl.Float64(),
    "proj_wins_sd": pl.Float64(),
    "proj_wins_p10": pl.Float64(),
    "proj_wins_p90": pl.Float64(),
    "proj_wins_se": pl.Float64(),
    "p_division": pl.Float64(),
    **{f"p_seed_{k}": pl.Float64() for k in range(1, _SEEDS + 1)},
    "mean_seed": pl.Float64(),
    "p_top4": pl.Float64(),
    "p_top6": pl.Float64(),
    "p_play_in": pl.Float64(),
    "p_playoffs": pl.Float64(),
    "p_playoffs_se": pl.Float64(),
    "p_lottery": pl.Float64(),
    "p_pick_1": pl.Float64(),
    "p_drawn_pick": pl.Float64(),
    "mean_pick": pl.Float64(),
    "n_sims": pl.Int64(),
}

_GAME_COLS = ("season", "game_id", "home_team_id", "away_team_id", "home_pts", "away_pts", "neutral_site")
#: :data:`_GAME_COLS` plus the rest-and-travel margin (:func:`_with_rest_travel`), what the sims read.
_SIM_COLS = (*_GAME_COLS, "margin_adj")


@dataclass(frozen=True)
class GameModel:
    """As-of ratings and the constants that turn them into game margins.

    Attributes:
        ratings: One row per team: ``team_id`` (Int64), ``adj_net_rtg`` and ``adj_net_rtg_sd``
            (the posterior sd of the net rating), points per 100.
        hfa: The ridge's home term, points per 100 for the home offense over a neutral court.
        poss: Mean possessions per team per game.
        margin_sd: The probit scale of a game's margin, points.
        prior_sd: The posterior sd of a team with no possessions (the prior), points per 100.
    """

    ratings: pl.DataFrame
    hfa: float
    poss: float
    margin_sd: float
    prior_sd: float

    def margin(self, net_home: np.ndarray, net_away: np.ndarray, neutral: np.ndarray | bool = False) -> np.ndarray:
        """Expected home margin in points for home / away net ratings; no home term at a neutral site."""
        margin: np.ndarray = (
            (net_home - net_away + 2.0 * self.hfa * (1.0 - np.asarray(neutral, dtype=float))) * self.poss / 100.0
        )
        return margin


@dataclass(frozen=True)
class PreseasonPrior:
    """Last season's final ratings, regressed to the mean, as the prior of the as-of ridge.

    Attributes:
        ratings: One row per team: ``team_id`` (Int64), ``off_dev`` / ``def_dev`` (points per 100
            over / under the league average, already regressed) and ``new_team`` (the
            expansion default, :func:`preseason_prior`).
        hfa: Last season's home term, per 100; the as-of home term shrinks toward it. 0 when
            last season had no home games (see ``hfa_identified``).
        poss: Last season's possessions per team-game; likewise.
        s2: Last season's variance of points per 100 per possession; likewise.
        hfa_identified: False when every game last season was at a neutral site (the 2020
            bubbles): the ridge fit the term at an unidentified 0, so the as-of term is not shrunk.
    """

    ratings: pl.DataFrame
    hfa: float
    poss: float
    s2: float
    hfa_identified: bool = True


def _ridge_s2(rows: pl.DataFrame) -> float:
    return float((100.0 * rows.get_column("points").cast(pl.Float64)).var() or 0.0)


def preseason_prior(
    prev_rows: pl.DataFrame,
    teams: list[int],
    *,
    league_id: str = "00",
    regression: float | None = None,
    new_team_quantile: float | None = None,
    prev_teams: list[int] | None = None,
) -> PreseasonPrior | None:
    """The preseason prior from last season's possessions.

    Last season's final ratings are BB-D19's published ridge
    (:func:`~sportsdataverse._common.team_strength.possession_ridge_ratings` at
    :data:`~sportsdataverse._common.team_strength.RIDGE_LAMBDA`). Each team's offense and defense
    coefficient is multiplied by the fitted regression factor (:data:`PRIOR_CONSTANTS`). A team
    that did not play last season (an expansion team, ``new_team``) starts at the
    ``new_team_quantile`` of last season's net ratings, unregressed, split evenly between offense
    and defense; so does a returning team with no possession row last season.

    Args:
        prev_rows: Last season's regular-season possession rows
            (:data:`~sportsdataverse._common.team_season_rates.RATE_ROWS_SCHEMA`).
        teams: This season's team ids (Int64).
        league_id: ``"00"`` NBA or ``"10"`` WNBA.
        regression: Override the fitted factor (the fitting script scans it).
        new_team_quantile: Override the fitted new-team quantile.
        prev_teams: Last season's team ids, from its schedule; ``new_team`` is a team not among
            them. None: the teams with a possession row last season.

    Returns:
        A :class:`PreseasonPrior`, or None when ``prev_rows`` is empty.
    """
    from sportsdataverse._common.team_strength import RIDGE_LAMBDA

    if prev_rows.height == 0:
        return None
    reg, new_q = PRIOR_CONSTANTS[league_id]
    reg = reg if regression is None else regression
    new_q = new_q if new_team_quantile is None else new_team_quantile
    final = possession_ridge_ratings(prev_rows, lam=RIDGE_LAMBDA[league_id])
    new_net = float(final.get_column("adj_net_rtg").quantile(new_q, interpolation="linear"))
    devs = final.select(
        "team_id",
        (pl.col("adj_off_rtg") - pl.col("adj_off_rtg").mean()).alias("o"),
        (pl.col("adj_def_rtg") - pl.col("adj_def_rtg").mean()).alias("d"),
    )
    prev_ids = set(final.get_column("team_id").to_list()) if prev_teams is None else set(prev_teams)
    ids = pl.DataFrame({"team_id": sorted(set(teams))}, schema={"team_id": pl.Int64()})
    assert ids.schema["team_id"] == devs.schema["team_id"], "team_id dtype differs across the join"
    ratings = ids.join(devs, on="team_id", how="left", validate="1:1").select(
        "team_id",
        pl.when(pl.col("o").is_null()).then(pl.lit(new_net / 2.0)).otherwise(reg * pl.col("o")).alias("off_dev"),
        pl.when(pl.col("d").is_null()).then(pl.lit(-new_net / 2.0)).otherwise(reg * pl.col("d")).alias("def_dev"),
        ~pl.col("team_id").is_in(sorted(prev_ids)).alias("new_team"),
    )
    poss = prev_rows.height / (2.0 * prev_rows.get_column("game_id").n_unique())
    # every game neutral (the 2020 bubbles): the ridge fits the unidentified term at 0, no target
    identified = bool((~prev_rows.get_column("neutral_site").fill_null(False)).any())
    return PreseasonPrior(ratings, float(final.get_column("hfa")[0]), poss, _ridge_s2(prev_rows), identified)


def _team_k_miss(prior: PreseasonPrior, lam: float, k_miss: float) -> pl.Expr:
    """Per-team prior-miss pseudo-count: ``k_miss``, but ``lam`` for an expansion team.

    :data:`PRIOR_MISS_POSS` was fit on returning teams only (``tools/fit_pro_rating_sd.py``); an
    expansion team's prior is a quantile default, not a regressed rating, so it keeps the posterior.
    """
    if "new_team" not in prior.ratings.columns:
        return pl.lit(k_miss, dtype=pl.Float64)
    return pl.when(pl.col("new_team") == True).then(lam).otherwise(k_miss).cast(pl.Float64)  # noqa: E712


def _rated_sd(
    rat: pl.DataFrame, rows: pl.DataFrame, prior: PreseasonPrior | None, lam: float, k_miss: float, s2: float
) -> pl.DataFrame:
    """``team_id``, ``adj_net_rtg`` and its error sd (:data:`PRIOR_MISS_POSS`) for :func:`as_of_game_model`."""
    kk = pl.col("_k_miss") if prior is not None else pl.lit(k_miss)

    def side_var(n: pl.Expr) -> pl.Expr:  # k_miss = lam reduces this to s2 / (n + lam)
        n = n.fill_null(0)
        return (lam / (n + lam)) ** 2 * s2 / kk + n * s2 / (n + lam) ** 2

    n_off = rows.group_by(pl.col("offense_team_id").alias("team_id")).len("n_off")
    n_def = rows.group_by(pl.col("defense_team_id").alias("team_id")).len("n_def")
    for frame in (n_off, n_def):
        assert frame.schema["team_id"] == rat.schema["team_id"], "team_id dtype differs across the joins"
    if prior is not None:
        assert prior.ratings.schema["team_id"] == rat.schema["team_id"], "team_id dtype differs across the joins"
        rat = rat.join(
            prior.ratings.select("team_id", _team_k_miss(prior, lam, k_miss).alias("_k_miss")),
            on="team_id",
            how="left",
            validate="1:1",
        ).with_columns(pl.col("_k_miss").fill_null(k_miss))
    return (
        rat.join(n_off, on="team_id", how="left", validate="1:1")
        .join(n_def, on="team_id", how="left", validate="1:1")
        .select(
            "team_id",
            "adj_net_rtg",
            (side_var(pl.col("n_off")) + side_var(pl.col("n_def"))).sqrt().alias("adj_net_rtg_sd"),
        )
    )


def as_of_game_model(
    rows: pl.DataFrame,
    *,
    league_id: str = "00",
    prior: PreseasonPrior | None = None,
    hfa_poss: float | None = None,
    prior_poss: float | None = None,
) -> GameModel:
    """The season sim's game model from the possessions played so far.

    Args:
        rows: Possession rows (:data:`~sportsdataverse._common.team_season_rates.RATE_ROWS_SCHEMA`)
            of the games before the as-of date only.
        league_id: ``"00"`` NBA or ``"10"`` WNBA; selects :data:`SIM_CONSTANTS`.
        prior: The preseason prior (:func:`preseason_prior`). The ridge then shrinks each team
            toward its prior instead of toward average, and a team with no possession yet is
            rated at its prior. None: every team starts average.
        hfa_poss: Override the fitted home-term pseudo-count (:data:`HFA_PSEUDO_POSS`; the fitting
            script scans it). 0 leaves the home term unshrunk.
        prior_poss: Override :data:`PRIOR_MISS_POSS`, the pseudo-count of the prior's miss in
            ``adj_net_rtg_sd``; the ``SIM_CONSTANTS`` penalty gives the posterior sd. Used only
            with a ``prior``.

    Returns:
        A :class:`GameModel`. The home term is shrunk toward last season's (the prior's); with no
        prior, or a prior season with no home games, it is free. ``adj_net_rtg_sd`` is the error sd
        of the net rating: with a prior, the prior's miss (:data:`PRIOR_MISS_POSS`) at the weight
        the ridge leaves it plus the possessions' sampling noise; with none, the ridge posterior
        ``s2 / (n_off + lam) + s2 / (n_def + lam)``. With no rows and no prior, every
        team is average (no ratings) and the home term is 0; with a prior and no rows, the ratings
        are the prior and the home term, possessions and per-possession variance are last
        season's.

    Raises:
        ValueError: If ``league_id`` has no :data:`SIM_CONSTANTS` entry.
    """
    if league_id not in SIM_CONSTANTS:
        raise ValueError(f"league_id must be one of {sorted(SIM_CONSTANTS)}, got {league_id!r}")
    lam, sd = SIM_CONSTANTS[league_id]
    k = HFA_PSEUDO_POSS[league_id] if hfa_poss is None else hfa_poss
    # the prior's miss pseudo-count; with no prior the ratings shrink to average and k_miss = lam
    k_miss = lam if prior is None else (PRIOR_MISS_POSS[league_id] if prior_poss is None else prior_poss)
    if prior is None or not prior.hfa_identified:  # no as-of target: the home term is free
        k = 0.0
    schema = {"team_id": pl.Int64(), "adj_net_rtg": pl.Float64(), "adj_net_rtg_sd": pl.Float64()}
    if rows.height == 0:
        if prior is None:
            return GameModel(pl.DataFrame(schema=schema), 0.0, 100.0, sd, float("nan"))
        prior_sd = float(np.sqrt(2.0 * prior.s2 / k_miss))
        ratings = prior.ratings.select(
            "team_id",
            (pl.col("off_dev") - pl.col("def_dev")).alias("adj_net_rtg"),
            (2.0 * prior.s2 / _team_k_miss(prior, lam, k_miss)).sqrt().alias("adj_net_rtg_sd"),
        ).cast(schema)
        return GameModel(ratings, prior.hfa, prior.poss, sd, prior_sd)
    rat = possession_ridge_ratings(
        rows,
        lam=lam,
        prior=None if prior is None else prior.ratings,
        hfa_prior=None if prior is None or not k else (prior.hfa, k),
    )
    if prior is not None:  # a team with no possession yet is rated at its prior
        unseen = prior.ratings.join(rat.select("team_id"), on="team_id", how="anti")
        rat = pl.concat(
            [
                rat.select("team_id", "adj_net_rtg", "hfa"),
                unseen.select(
                    "team_id",
                    (pl.col("off_dev") - pl.col("def_dev")).alias("adj_net_rtg"),
                    pl.lit(rat.get_column("hfa")[0], dtype=pl.Float64).alias("hfa"),
                ),
            ]
        )
    s2 = _ridge_s2(rows)
    ratings = _rated_sd(rat, rows, prior, lam, k_miss, s2).cast(schema)
    poss = rows.height / (2.0 * rows.get_column("game_id").n_unique())
    return GameModel(ratings, float(rat.get_column("hfa")[0]), poss, sd, float(np.sqrt(2.0 * s2 / k_miss)))


def _team_arrays(model: GameModel, teams: list[int]) -> tuple[np.ndarray, np.ndarray]:
    """(net, sd) per team in ``teams`` order; a team the model has not seen is average."""
    net = dict(zip(model.ratings["team_id"].to_list(), model.ratings["adj_net_rtg"].to_list(), strict=True))
    sd = dict(zip(model.ratings["team_id"].to_list(), model.ratings["adj_net_rtg_sd"].to_list(), strict=True))
    prior = model.prior_sd if np.isfinite(model.prior_sd) else 0.0
    return np.array([net.get(t, 0.0) for t in teams]), np.array([sd.get(t, prior) for t in teams])


def _noise_sd(model: GameModel, sd_home: np.ndarray, sd_away: np.ndarray, uncertain: bool) -> np.ndarray:
    """Per-game noise sd: the probit scale less the rating variance the season shift carries."""
    var = model.margin_sd**2 - (sd_home**2 + sd_away**2) * (model.poss / 100.0) ** 2 * float(uncertain)
    # the caller caps sd so var >= margin_sd**2 / 4; the floor only absorbs rounding
    residual_sd: np.ndarray = np.sqrt(np.maximum(var, 0.25 * model.margin_sd**2))
    return residual_sd


def _play_game(model: GameModel, net: np.ndarray, noise: float, home: int, away: int, rng: np.random.Generator) -> bool:
    """One simulated game between two teams (``net`` already shifted): True if home wins."""
    return bool(model.margin(net[home], net[away]) + noise * rng.standard_normal() > 0)


def _simulate_games(
    model: GameModel,
    net: np.ndarray,
    sd: np.ndarray,
    h: np.ndarray,
    a: np.ndarray,
    played: tuple[np.ndarray, np.ndarray, np.ndarray],
    *,
    neutral: np.ndarray | bool = False,
    adj: np.ndarray | float = 0.0,
    n_sims: int,
    wnba: bool,
    uncertain: bool,
    rng: np.random.Generator,
) -> tuple[np.ndarray, np.ndarray | None, np.ndarray, np.ndarray, np.ndarray]:
    """``(wins, pair_diff, point_diff, shift, margins)`` per simulated season, the played games included.

    ``adj`` (points, per game) is added to each game's expected home margin: rest and travel.
    """
    w0, pd0, pair0 = played
    n_t = net.size
    shift = rng.standard_normal((n_sims, n_t)) * sd if uncertain else np.zeros((n_sims, n_t))
    scale = model.poss / 100.0
    margins = (
        model.margin(net[h], net[a], neutral)
        + adj
        + (shift[:, h] - shift[:, a]) * scale
        + _noise_sd(model, sd[h], sd[a], uncertain) * rng.standard_normal((n_sims, h.size))
    )
    home_won = margins > 0
    wins = np.broadcast_to(w0.astype(np.int16), (n_sims, n_t, n_t)).copy()
    pair = np.broadcast_to(pair0, (n_sims, n_t, n_t)).copy() if wnba else None
    for u in range(h.size):
        wins[:, h[u], a[u]] += home_won[:, u]
        wins[:, a[u], h[u]] += ~home_won[:, u]
        if pair is not None:
            pair[:, h[u], a[u]] += margins[:, u]
            pair[:, a[u], h[u]] -= margins[:, u]
    signs = np.zeros((h.size, n_t))
    signs[np.arange(h.size), h] = 1.0
    signs[np.arange(h.size), a] = -1.0
    return wins, pair, pd0 + margins @ signs, shift, margins


def _unscheduled_games(
    model: GameModel,
    teams: tuple[np.ndarray, np.ndarray, np.ndarray],
    extra: np.ndarray,
    uncertain: bool,
    rng: np.random.Generator,
) -> tuple[np.ndarray, np.ndarray]:
    """``(wins, point_diff)`` per simulated season of each team's ``extra`` games with no known opponent.

    ``extra`` is ``(n_sims, T)``. Each game is played against a league-average opponent (net
    rating 0, no rating error) at a neutral site, with the team's own rating shift. Nothing is
    drawn when no team has one.
    """
    net, sd, shift = teams
    n_sims, n_t = shift.shape
    if not extra.any():
        return np.zeros((n_sims, n_t), dtype=np.int64), np.zeros((n_sims, n_t))
    k = int(extra.max())
    noise = _noise_sd(model, sd, np.zeros_like(sd), uncertain)
    m = (net + shift)[:, :, None] * (model.poss / 100.0) + noise[None, :, None] * rng.standard_normal((n_sims, n_t, k))
    live = np.arange(k)[None, None, :] < extra[:, :, None]
    return ((m > 0) & live).sum(2), np.where(live, m, 0.0).sum(2)


def _add_cup_games(draws: CupDraws, wins: np.ndarray, point_diff: np.ndarray, need: np.ndarray) -> np.ndarray:
    """Add the Cup's regular-season games to each simulated season; returns the games still missing.

    The quarterfinals and semifinals are always added (the Cup owns them: the caller removes them
    from the schedule). A game between quarterfinal losers or a replacement game is added only
    when both teams still lack a game, so a slot the release has already filled is not added again.
    """
    rows = np.arange(need.shape[0])
    for j, kind in enumerate(draws.kind):
        h, a, m = draws.home[:, j], draws.away[:, j], draws.margin[:, j]
        live = (
            np.ones(rows.size, dtype=bool)
            if kind in ("quarterfinal", "semifinal")
            else (need[rows, h] > 0) & (need[rows, a] > 0)
        )
        need[rows, h] -= live
        need[rows, a] -= live
        wins[rows, h, a] += live & (m > 0)
        wins[rows, a, h] += live & (m <= 0)
        point_diff[rows, h] += np.where(live, m, 0.0)
        point_diff[rows, a] -= np.where(live, m, 0.0)
    unfilled: np.ndarray = np.maximum(need, 0)
    return unfilled


def _lottery_setup(
    chances: list[float] | None, n_t: int, league_id: str, season: int | None = None
) -> tuple[list[float] | tuple[int, ...] | None, int, int, bool]:
    """``(chances, lottery teams, draws, have_odds)``: the published chances unless ``chances`` overrides them."""
    n_lottery = n_t - (16 if league_id == "00" else WNBA_PLAYOFF_TEAMS)
    _check_chances(chances, n_lottery, league_id)
    lot_chances = chances if chances is not None else lottery_chances(league_id, n_lottery, season=season)
    draws = NBA_LOTTERY_DRAWS if league_id == "00" else WNBA_LOTTERY_DRAWS
    return lot_chances, n_lottery, draws, lot_chances is not None and n_lottery >= draws


def _season_games(schedule: pl.DataFrame, league_id: str) -> int | None:
    """:data:`NBA_SEASON_GAMES` while the release still lists TBD regular-season games, else None."""
    tbd = schedule.filter(
        (pl.col("season_type") == "regular-season")
        & ((pl.col("home_team_id").cast(pl.Int64) <= 0) | (pl.col("away_team_id").cast(pl.Int64) <= 0))
    )
    return NBA_SEASON_GAMES if league_id == "00" and tbd.height else None


def _play_in(
    model: GameModel, net: np.ndarray, noise: np.ndarray, seeds: np.ndarray, conf: np.ndarray, rng: np.random.Generator
) -> np.ndarray:
    """``(T,)`` playoff berths for one NBA season: seeds 1-6, then the simulated play-in."""
    playoff: np.ndarray = np.zeros(seeds.size, dtype=bool)
    for c in np.unique(conf):
        by_seed = {int(seeds[t]): int(t) for t in np.flatnonzero(conf == c)}
        playoff[[by_seed[k] for k in range(1, 7)]] = True
        t7, t8, t9, t10 = (by_seed[k] for k in (7, 8, 9, 10))
        win78 = _play_game(model, net, float(noise[t7, t8]), t7, t8, rng)
        playoff[t7 if win78 else t8] = True
        loser78 = t8 if win78 else t7
        win910 = t9 if _play_game(model, net, float(noise[t9, t10]), t9, t10, rng) else t10
        last = _play_game(model, net, float(noise[loser78, win910]), loser78, win910, rng)
        playoff[loser78 if last else win910] = True
    return playoff


def _prior_arrays(prior_records: pl.DataFrame | None, index: dict[int, int]) -> tuple[np.ndarray, np.ndarray]:
    """(prior wins, prior games) per team index; zeros for a team with no prior season."""
    prior_w, prior_g = np.zeros(len(index)), np.zeros(len(index))
    if prior_records is not None:
        assert prior_records.schema["team_id"] == pl.Int64, "prior_records team_id must be Int64"
        for t, pw, plo in prior_records.select("team_id", "wins", "losses").iter_rows():
            if t in index:
                prior_w[index[t]], prior_g[index[t]] = pw, pw + plo
    return prior_w, prior_g


def _summary(
    sims: dict[str, np.ndarray], total_games: np.ndarray, *, league_id: str, draws: int, have_odds: bool
) -> dict[str, list]:
    """The per-team projection and odds columns from the simulated seasons."""
    seed_of, playoff, pick_of, total_wins = sims["seed_of"], sims["playoff"], sims["pick_of"], sims["total_wins"]
    n_sims, n_t = seed_of.shape
    nba = league_id == "00"
    none: list = [None] * n_t
    in_lottery = ~playoff
    with np.errstate(invalid="ignore"):
        mean_pick = np.where(in_lottery, pick_of, 0).sum(0) / in_lottery.sum(0)
    p_playoffs = playoff.mean(0)
    return {
        "proj_wins": total_wins.mean(0).tolist(),
        "proj_losses": (total_games - total_wins).mean(0).tolist(),
        "proj_wins_sd": total_wins.std(0).tolist(),
        "proj_wins_p10": np.quantile(total_wins, 0.1, axis=0).tolist(),
        "proj_wins_p90": np.quantile(total_wins, 0.9, axis=0).tolist(),
        "proj_wins_se": (total_wins.std(0) / np.sqrt(n_sims)).tolist(),
        "p_division": sims["leader"].mean(0).tolist() if nba else none,
        **{f"p_seed_{k}": (seed_of == k).mean(0).tolist() for k in range(1, _SEEDS + 1)},
        "mean_seed": seed_of.mean(0).tolist(),
        "p_top4": (seed_of <= 4).mean(0).tolist(),
        "p_top6": (seed_of <= 6).mean(0).tolist() if nba else none,
        "p_play_in": ((seed_of >= 7) & (seed_of <= 10)).mean(0).tolist() if nba else none,
        "p_playoffs": p_playoffs.tolist(),
        "p_playoffs_se": np.sqrt(p_playoffs * (1 - p_playoffs) / n_sims).tolist(),
        "p_lottery": in_lottery.mean(0).tolist(),
        "p_pick_1": (pick_of == 1).mean(0).tolist() if have_odds else none,
        "p_drawn_pick": ((pick_of >= 1) & (pick_of <= draws)).mean(0).tolist() if have_odds else none,
        "mean_pick": [None if not have_odds or np.isnan(v) else float(v) for v in mean_pick],
        "n_sims": [n_sims] * n_t,
    }


def _rank_seasons(
    sims: tuple[np.ndarray, np.ndarray | None, np.ndarray, np.ndarray],
    model: GameModel,
    net: np.ndarray,
    noise: np.ndarray,
    labels: tuple[np.ndarray, np.ndarray],
    *,
    league_id: str,
    lottery: tuple,
    rng: np.random.Generator,
    unscheduled: tuple[np.ndarray, np.ndarray],
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Rank every simulated season, run the play-in, and order its lottery slots.

    Returns:
        ``(seed_of, leader, playoff, slot_team, slot_chance)``: per season and team the seed, the
        division-winner flag and the playoff berth; per season and lottery slot the team index
        and its chances (unused when the league has no published chances).
    """
    wins, pair, point_diff, shift = sims
    conf, div = labels
    lot_chances, n_lottery, prior_w, prior_g, total_wins, total_games = lottery
    n_sims, n_t = point_diff.shape
    seed_of: np.ndarray = np.zeros((n_sims, n_t), dtype=np.int64)
    leader: np.ndarray = np.zeros((n_sims, n_t), dtype=bool)
    playoff: np.ndarray = np.zeros((n_sims, n_t), dtype=bool)
    slot_team: np.ndarray = np.zeros((n_sims, max(n_lottery, 0)), dtype=np.int64)
    slot_chance = np.ones((n_sims, max(n_lottery, 0)))
    for s in range(n_sims):
        pair_s = None if pair is None else pair[s]
        xw = unscheduled[0][s]
        season_s = Season(
            wins[s],
            point_diff[s],
            conf,
            div,
            league_id=league_id,
            rng=rng,
            pair_diff=pair_s,
            extra=(xw, unscheduled[1][s] - xw),
        )
        seed_of[s] = season_s.seeds()
        leader[s] = season_s.leader
        if league_id == "00":
            playoff[s] = _play_in(model, net + shift[s], noise, seed_of[s], conf, rng)
        else:
            playoff[s] = seed_of[s] <= WNBA_PLAYOFF_TEAMS
        if lot_chances is not None:
            out_ = np.flatnonzero(~playoff[s])
            pct = season_s.pct[out_]
            if league_id == "10":
                comb = (prior_w[out_] + total_wins[s, out_]) / (prior_g[out_] + total_games[s, out_])
                order, sc = lottery_slots(comb, pct, lot_chances, rng)
            else:
                order, sc = lottery_slots(pct, np.zeros(out_.size), lot_chances, rng)
            slot_team[s], slot_chance[s] = out_[order], sc
    return seed_of, leader, playoff, slot_team, slot_chance


def _check_inputs(games: pl.DataFrame, model: GameModel, *, league_id: str, n_sims: int) -> None:
    """The argument checks of :func:`simulate_pro_season` (see its ``Raises``)."""
    if league_id not in SIM_CONSTANTS:
        raise ValueError(f"league_id must be one of {sorted(SIM_CONSTANTS)}, got {league_id!r}")
    if games.get_column("season").n_unique() != 1:
        raise ValueError("games must hold exactly one season")
    for key in ("home_team_id", "away_team_id"):
        if games.schema[key] != model.ratings.schema["team_id"]:
            raise TypeError(f"{key} is {games.schema[key]}, model team_id is {model.ratings.schema['team_id']}")
    if n_sims < 1:
        raise ValueError(f"n_sims must be at least 1, got {n_sims}")


def _check_chances(chances: list[float] | None, n_lottery: int, league_id: str) -> None:
    """Caller-supplied lottery chances: one positive, finite value per lottery team, at least the draws."""
    if chances is not None and (
        len(chances) != n_lottery
        or len(chances) < (NBA_LOTTERY_DRAWS if league_id == "00" else WNBA_LOTTERY_DRAWS)
        or not all(np.isfinite(chances))
        or min(chances, default=0) <= 0
    ):
        raise ValueError(f"chances must be {n_lottery} positive, finite values (at least the draws), got {chances}")


def simulate_pro_season(
    games: pl.DataFrame,
    model: GameModel,
    *,
    league_id: str = "00",
    n_sims: int = 10_000,
    seed: int = 20261103,
    prior_records: pl.DataFrame | None = None,
    chances: list[float] | None = None,
    rating_uncertainty: bool = True,
    as_of_date: dt.date | None = None,
    season_games: int | None = None,
    cup: CupInputs | None = None,
) -> pl.DataFrame:
    """Monte Carlo of one regular season's remaining games, with standings, play-in and lottery.

    Args:
        games: One season's regular-season games: ``season``, ``game_id``, ``home_team_id``,
            ``away_team_id`` (stats.nba ids, Int64, the dtype of ``model``'s team ids; ESPN-keyed
            schedules are not aligned here, :func:`nba_season_sim` builds this input),
            ``home_pts`` / ``away_pts`` (null for a game to simulate), and
            optionally ``neutral_site`` (no home term; :mod:`sportsdataverse.nba.nba_neutral_site`)
            and ``margin_adj`` (points added to the game's expected home margin: rest and travel,
            :func:`_with_rest_travel`).
        model: The game model (:func:`as_of_game_model`).
        league_id: ``"00"`` NBA or ``"10"`` WNBA.
        n_sims: Simulated seasons.
        seed: Seeds the generator; the same inputs and seed give the same output.
        prior_records: WNBA only: the previous regular season's ``team_id``, ``wins``,
            ``losses``, added to the season's record for the lottery order. A team with no row
            (an expansion team) counts this season only.
        chances: Lottery chances per slot, worst first, overriding the published table; one
            positive, finite value per lottery team. Without it, a lottery size with no
            published table leaves the pick columns null and warns.
        rating_uncertainty: Draw one rating shift per team per season (see the module doc).
            False keeps the ratings fixed; the validation reports both.
        as_of_date: Carried into the output only.
        season_games: Games per team in the full season; a team's missing games are played
            against a league-average opponent (the module doc). None: the known games only.
        cup: NBA only: the season's Cup (:func:`sportsdataverse.nba.nba_cup.cup_inputs`). The
            Cup is simulated inside each season and its knockout's regular-season games are
            played against real simulated opponents before any league-average fill (the module
            doc); its knockout games are dropped from ``games``, the Cup plays them. With a
            Cup, ``season_games`` defaults to :data:`NBA_SEASON_GAMES`.

    Returns:
        One row per team in :data:`SIM_SCHEMA` (``games_remaining`` counts the missing games).

    Raises:
        ValueError: If ``games`` holds more than one season, ``league_id`` is unknown,
            ``n_sims < 1``, ``chances`` is malformed, a conference (NBA) or the league (WNBA)
            has more than 15 teams, or the Cup's teams or unplayed games are not the season's.
        TypeError: If a team-id dtype differs from the model's ``team_id``.
    """
    return _simulate_season(
        games,
        model,
        league_id=league_id,
        n_sims=n_sims,
        seed=seed,
        prior_records=prior_records,
        chances=chances,
        rating_uncertainty=rating_uncertainty,
        as_of_date=as_of_date,
        season_games=season_games,
        cup=cup,
    )[0]


def _cup_columns(cup: CupInputs, future: pl.DataFrame, teams: list[int], h: np.ndarray, a: np.ndarray) -> np.ndarray:
    """The positions of the Cup's unplayed Group Play games among the season's unplayed games."""
    if cup.teams != teams:
        raise ValueError("the Cup's teams are not the season's")
    pos = {g: i for i, g in enumerate(future.get_column("game_id").to_list())}
    missing = [g for g in cup.future_ids if g not in pos]
    if missing:
        raise ValueError(f"Cup games to play that the season has played or lacks: {missing[:5]}")
    cols: np.ndarray = np.array([pos[g] for g in cup.future_ids], dtype=np.int64)
    if not (np.array_equal(h[cols], cup.future[0]) and np.array_equal(a[cols], cup.future[1])):
        raise ValueError("the Cup's home and away teams differ from the season's")
    return cols


class _GameTerms(TypedDict):
    """Per-game terms of :func:`_simulate_games` read off the games frame."""

    neutral: np.ndarray | bool
    adj: np.ndarray | float


def _game_terms(future: pl.DataFrame) -> _GameTerms:
    """``neutral`` (no home term) and ``adj`` (rest-and-travel points) of the games to simulate."""
    cols = future.columns
    return _GameTerms(
        neutral=future["neutral_site"].fill_null(False).to_numpy() if "neutral_site" in cols else False,
        adj=future["margin_adj"].fill_null(0.0).to_numpy() if "margin_adj" in cols else 0.0,
    )


def _simulate_season(
    games: pl.DataFrame,
    model: GameModel,
    *,
    league_id: str = "00",
    n_sims: int = 10_000,
    seed: int = 20261103,
    prior_records: pl.DataFrame | None = None,
    chances: list[float] | None = None,
    rating_uncertainty: bool = True,
    as_of_date: dt.date | None = None,
    season_games: int | None = None,
    cup: CupInputs | None = None,
) -> tuple[pl.DataFrame, CupDraws | None]:
    """:func:`simulate_pro_season`, with the simulated Cups when ``cup`` is given."""
    frame, cup_draws, _ = _simulate_season_draws(
        games,
        model,
        league_id=league_id,
        n_sims=n_sims,
        seed=seed,
        prior_records=prior_records,
        chances=chances,
        rating_uncertainty=rating_uncertainty,
        as_of_date=as_of_date,
        season_games=season_games,
        cup=cup,
    )
    return frame, cup_draws


def _simulate_season_draws(
    games: pl.DataFrame,
    model: GameModel,
    *,
    league_id: str = "00",
    n_sims: int = 10_000,
    seed: int = 20261103,
    prior_records: pl.DataFrame | None = None,
    chances: list[float] | None = None,
    rating_uncertainty: bool = True,
    as_of_date: dt.date | None = None,
    season_games: int | None = None,
    cup: CupInputs | None = None,
) -> tuple[pl.DataFrame, CupDraws | None, tuple[list[int], np.ndarray]]:
    """:func:`_simulate_season` plus ``(team_ids, total_wins)``: wins per draw, columns in sorted ``team_ids``."""
    if cup is not None:
        if league_id != "00":
            raise ValueError("cup is NBA only")
        if games.get_column("season").unique().to_list() != [cup.season]:
            raise ValueError(
                f"the Cup is season {cup.season}, the games {games.get_column('season').unique().to_list()}"
            )
        games = games.filter(~pl.col("game_id").is_in(list(cup.knockout_ids)))
        season_games = NBA_SEASON_GAMES if season_games is None else season_games
    _check_inputs(games, model, league_id=league_id, n_sims=n_sims)
    rng = np.random.default_rng(seed)
    teams = sorted(set(games["home_team_id"].to_list()) | set(games["away_team_id"].to_list()))
    index = {t: i for i, t in enumerate(teams)}
    n_t = len(teams)
    conf, div = team_labels(teams, league_id)
    if max(np.unique(conf, return_counts=True)[1]) > _SEEDS:
        raise ValueError(f"more than {_SEEDS} teams in a seeding table; SIM_SCHEMA has p_seed_1..{_SEEDS}")
    is_played = pl.col("home_pts").is_not_null() & pl.col("away_pts").is_not_null()
    played = results_arrays(games.filter(is_played), index)
    future = games.filter(~is_played)
    net, sd = _team_arrays(model, teams)
    # the shift of two teams may carry at most 3/4 of a game's variance, so the per-game noise
    # (``_noise_sd``) can always restore the margin_sd marginal; binds only near the prior
    sd = np.minimum(sd, np.sqrt(0.375) * model.margin_sd / (model.poss / 100.0))
    h = np.array([index[t] for t in future["home_team_id"].to_list()], dtype=np.int64)
    a = np.array([index[t] for t in future["away_team_id"].to_list()], dtype=np.int64)
    wins, pair, point_diff, shift, margins = _simulate_games(
        model,
        net,
        sd,
        h,
        a,
        played,
        **_game_terms(future),
        n_sims=n_sims,
        wnba=league_id == "10",
        uncertain=rating_uncertainty,
        rng=rng,
    )
    noise = _noise_sd(model, sd[:, None], sd[None, :], rating_uncertainty)
    known = played[0].sum(1) + played[0].sum(0) + np.bincount(h, minlength=n_t) + np.bincount(a, minlength=n_t)
    missing = np.zeros(n_t, dtype=np.int64) if season_games is None else np.maximum(season_games - known, 0)
    extra = np.broadcast_to(missing, (n_sims, n_t)).copy()
    cup_draws = None
    if cup is not None:
        cols = _cup_columns(cup, future, teams, h, a)
        cup_draws = simulate_cup_draws(cup, model, net[None, :] + shift, noise, margins[:, cols], rng)
        extra = _add_cup_games(cup_draws, wins, point_diff, extra)
    xw, xpd = _unscheduled_games(model, (net, sd, shift), extra, rating_uncertainty, rng)
    point_diff, total_wins, total_games = point_diff + xpd, wins.sum(2) + xw, wins.sum(2) + wins.sum(1) + extra
    season = int(games.get_column("season")[0])
    lot_chances, n_lottery, draws, have_odds = _lottery_setup(chances, n_t, league_id, season)
    prior_w, prior_g = _prior_arrays(prior_records, index)

    seed_of, leader, playoff, slot_team, slot_chance = _rank_seasons(
        (wins, pair, point_diff, shift),
        model,
        net,
        noise,
        (conf, div),
        league_id=league_id,
        lottery=(lot_chances if have_odds else None, n_lottery, prior_w, prior_g, total_wins, total_games),
        rng=rng,
        unscheduled=(xw, extra),
    )

    draws = draws if have_odds else 0
    pick_of: np.ndarray = np.zeros((n_sims, n_t), dtype=np.int64)
    if have_odds:
        np.put_along_axis(pick_of, slot_team, draw_picks(slot_chance, draws, rng), axis=1)
    sims = {"seed_of": seed_of, "leader": leader, "playoff": playoff, "pick_of": pick_of, "total_wins": total_wins}
    out = {
        "season": [season] * n_t,
        "as_of_date": [as_of_date] * n_t,
        "team_id": teams,
        "conference": conf.tolist(),
        "division": div.tolist(),
        "wins": played[0].sum(1).tolist(),
        "losses": played[0].sum(0).tolist(),
        "games_remaining": (np.bincount(h, minlength=n_t) + np.bincount(a, minlength=n_t) + missing).tolist(),
        "adj_net_rtg": net.tolist(),
        "adj_net_rtg_sd": sd.tolist(),
        **_summary(sims, total_games, league_id=league_id, draws=draws, have_odds=have_odds),
    }
    return pl.DataFrame(out, schema=SIM_SCHEMA).sort("conference", "mean_seed"), cup_draws, (teams, total_wins)


def _regular_games(schedule: pl.DataFrame, as_of_date: dt.date | None, league_id: str = "00") -> pl.DataFrame:
    """The regular-season games, scores blanked on and after ``as_of_date``, with ``neutral_site``.

    Games without both teams are dropped: until December the release lists the NBA Cup knockout
    games with TBD teams (``team_id`` 0), which are not on any team's schedule yet.
    """
    reg = (
        schedule.filter(pl.col("season_type") == "regular-season")
        .with_columns(
            pl.col("game_id").cast(pl.Utf8),
            pl.col("game_date").cast(pl.Utf8).str.slice(0, 10).str.to_date().alias("game_date"),
            pl.col("home_team_id").cast(pl.Int64),
            pl.col("away_team_id").cast(pl.Int64),
            nba_neutral_site._neutral_site(schedule, league_id).alias("neutral_site"),
        )
        .filter((pl.col("home_team_id") > 0) & (pl.col("away_team_id") > 0))
    )
    if as_of_date is not None:
        future = pl.col("game_date") >= as_of_date
        reg = reg.with_columns(
            pl.when(future).then(None).otherwise(pl.col(c)).alias(c) for c in ("home_pts", "away_pts")
        )
    return reg


def _with_rest_travel(games: pl.DataFrame, schedule: pl.DataFrame, league_id: str) -> pl.DataFrame:
    """``games`` with ``margin_adj``: the rest-and-travel points of each game (:mod:`~sportsdataverse.nba.nba_rest_travel`).

    The rest sequence is the schedule's regular-season and Cup games with both teams known, played
    or not: it uses the dates and sites only, which the schedule fixes before the tip. Zero for a
    league with no fitted effect, and (with a warning) when a game cannot be placed.
    """
    zero = games.with_columns(pl.lit(0.0).alias("margin_adj"))
    if league_id not in REST_TRAVEL_CONSTANTS or games.height == 0:
        return zero
    seq = (
        schedule.filter(pl.col("season_type").is_in(["regular-season", "nba-cup"]))
        .select(
            pl.col("season").cast(pl.Int64),
            pl.col("game_id").cast(pl.Utf8),
            pl.col("game_date").cast(pl.Utf8).str.slice(0, 10).str.to_date(),
            pl.col("home_team_id").cast(pl.Int64),
            pl.col("away_team_id").cast(pl.Int64),
        )
        .filter((pl.col("home_team_id") > 0) & (pl.col("away_team_id") > 0))
    )
    try:
        diffs = game_rest_travel(seq, league_id)
    except ValueError as exc:  # a team or site missing from game_sites.csv: no adjustment
        warnings.warn(f"no rest-and-travel adjustment: {exc}", stacklevel=3)
        return zero
    adj = diffs.select("game_id", pl.Series("margin_adj", rest_travel_margin(diffs, league_id), dtype=pl.Float64))
    assert adj.schema["game_id"] == games.schema["game_id"], "game_id dtype differs across the join"
    return games.join(adj, on="game_id", how="left", validate="1:1").with_columns(pl.col("margin_adj").fill_null(0.0))


def _load_inputs(
    season: int,
    as_of_date: dt.date | None,
    league_id: str,
    *,
    cup_schedule: pl.DataFrame | None = None,
    cup: Literal["auto", "always", "never"] = "auto",
    prior_poss: float | None = None,
) -> tuple[pl.DataFrame, GameModel, pl.DataFrame | None, int | None, CupInputs | None]:
    """(regular-season games, as-of game model, WNBA prior-season records, season games, Cup) from the releases.

    The Cup (NBA from 2024) is built while the release lists TBD games (``cup="auto"``) or
    always; ``cup_schedule`` None fetches stats.nba.com's schedule, and under ``"auto"`` a failed
    fetch warns and leaves the Cup out (the league-average fill covers its slots).
    """
    load_possessions, load_schedule, offset = _league_loaders(league_id)
    schedule = load_schedule([season - offset])
    games = _with_rest_travel(_regular_games(schedule, as_of_date, league_id), schedule, league_id)
    done = games.filter(pl.col("home_pts").is_not_null() & pl.col("away_pts").is_not_null())
    possessions = load_possessions([season - offset])
    rows = nba_possession_rate_rows(possessions, schedule, league_id=league_id)
    assert rows.schema["game_id"] == done.schema["game_id"], "game_id dtype differs between possessions and schedule"
    try:
        last_schedule = load_schedule([season - 1 - offset])
    except SeasonNotFoundError:  # the season before the release floor: no prior
        warnings.warn(f"no {season - 1} release: season {season} is simulated without a preseason prior", stacklevel=3)
        last_schedule = pl.DataFrame()
    prior = None
    if last_schedule.height:
        last_rows = nba_possession_rate_rows(
            load_possessions([season - 1 - offset]), last_schedule, league_id=league_id
        )
        last = _regular_games(last_schedule, None, league_id)
        prior = preseason_prior(
            last_rows,
            sorted(set(games["home_team_id"].to_list()) | set(games["away_team_id"].to_list())),
            league_id=league_id,
            prev_teams=sorted(set(last["home_team_id"].to_list()) | set(last["away_team_id"].to_list())),
        )
    model = as_of_game_model(
        rows.join(done.select("game_id"), on="game_id", how="semi"),
        league_id=league_id,
        prior=prior,
        prior_poss=prior_poss,
    )
    records = None
    if league_id == "10" and last_schedule.height:
        records = _records(_regular_games(last_schedule, None, league_id))
    season_games = _season_games(schedule, league_id)
    cup_in = None
    if league_id == "00" and season >= CUP_FIRST_SEASON and (cup == "always" or (cup == "auto" and season_games)):
        cup_in = _cup_inputs(
            season, as_of_date, cup_schedule, games, possessions, last_schedule, strict=cup == "always"
        )
    return games, model, records, season_games, cup_in


def _cup_inputs(
    season: int,
    as_of_date: dt.date | None,
    cup_schedule: pl.DataFrame | None,
    games: pl.DataFrame,
    possessions: pl.DataFrame,
    last_schedule: pl.DataFrame,
    *,
    strict: bool,
) -> CupInputs | None:
    """The season's Cup, or None (with a warning) when stats.nba.com's schedule cannot be read."""
    from sportsdataverse.nba.nba_cup import cup_inputs, fetch_cup_schedule

    try:
        sched = cup_schedule if cup_schedule is not None else fetch_cup_schedule(season)
    except Exception as exc:  # stats.nba.com unreachable: the league-average fill stands in
        if strict:
            raise
        warnings.warn(
            f"no NBA Cup schedule ({type(exc).__name__}): its knockout slots get league-average opponents",
            stacklevel=4,
        )
        return None
    last = _regular_games(last_schedule, None, "00") if last_schedule.height else None
    return cup_inputs(sched, games=games, possessions=possessions, last_games=last, as_of_date=as_of_date)


@overload
def nba_season_sim(
    season: int,
    *,
    as_of_date: dt.date | None = None,
    league_id: str = "00",
    n_sims: int = 10_000,
    seed: int = 20261103,
    chances: list[float] | None = None,
    cup_schedule: pl.DataFrame | None = None,
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...
@overload
def nba_season_sim(
    season: int,
    *,
    as_of_date: dt.date | None = None,
    league_id: str = "00",
    n_sims: int = 10_000,
    seed: int = 20261103,
    chances: list[float] | None = None,
    cup_schedule: pl.DataFrame | None = None,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...
def nba_season_sim(
    season: int,
    *,
    as_of_date: dt.date | None = None,
    league_id: str = "00",
    n_sims: int = 10_000,
    seed: int = 20261103,
    chances: list[float] | None = None,
    cup_schedule: pl.DataFrame | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Season sim as of a date: projected W-L, division, seed, play-in, playoff and lottery odds.

    Reads the ``{nba,wnba}_stats_schedules`` and ``_possessions`` releases for the season and the
    one before, fits the game model on the regular-season games played before ``as_of_date``,
    shrunk toward last season's final ratings (:func:`as_of_game_model`, :func:`preseason_prior`),
    and simulates the rest (:func:`simulate_pro_season`). Before the first game the ratings are
    the prior alone. The rules applied to each simulated season
    are in :mod:`sportsdataverse.nba.nba_season_rules`.

    Args:
        season: The season, named by the year it ends (``2027`` is 2026-27); the WNBA season is
            its calendar year.
        as_of_date: Games on or after this date are simulated even when the release has their
            score (a backtest). None: every game with a score counts as played.
        league_id: ``"00"`` NBA or ``"10"`` WNBA.
        n_sims: Simulated seasons (Monte Carlo error: see :data:`SIM_SCHEMA`'s ``_se`` columns).
        seed: Seeds the generator; the same release data and seed give the same output.
        chances: Lottery chances per slot, worst record first, one per lottery team; overrides the
            published table (:data:`~sportsdataverse.nba.nba_season_rules.WNBA_LOTTERY_CHANCES`
            covers WNBA lotteries of 4, 5 and 7 teams; its 7-team table gives slots 1 and 2 the
            same chances, as the 2027 lottery's tie did).
        cup_schedule: NBA: stats.nba.com's schedule for the season
            (:func:`~sportsdataverse.nba.nba_stats.nba_stats_scheduleleaguev2`), which marks the
            Cup games. Read only while the release lists TBD Cup games; None fetches it then
            (a residential connection), and a failed fetch falls back to league-average
            opponents for the Cup slots with a warning.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per team (stats.nba.com ``team_id``, Int64), sorted by conference and mean seed:

        * ``wins`` / ``losses`` so far, ``games_remaining``, and the as-of ``adj_net_rtg`` with its
          posterior sd ``adj_net_rtg_sd`` (capped so two teams' shift carries at most 3/4 of a
          game's variance; it binds only near the prior, before many games are played).
        * ``proj_wins`` / ``proj_losses`` (means), ``proj_wins_sd``, the 10th and 90th
          percentiles, and ``proj_wins_se`` (the Monte Carlo error of the mean).
        * ``p_division`` (NBA), ``p_seed_1`` .. ``p_seed_15`` (the regular-season finish in the
          conference, NBA, or the league, WNBA) and ``mean_seed``.
        * ``p_top4`` (first-round home court), ``p_top6`` (NBA, straight to the playoffs),
          ``p_play_in`` (NBA, seeds 7-10), ``p_playoffs`` (NBA: top 6 or through the play-in;
          WNBA: top 8) and its Monte Carlo ``p_playoffs_se``.
        * ``p_lottery``, ``p_pick_1``, ``p_drawn_pick`` (a pick from the drawing: the NBA's top
          four, the WNBA's top two) and ``mean_pick`` (given a lottery finish). The pick columns
          are null, with a :class:`UserWarning` naming the league, season and lottery size, when
          ``chances`` is not passed and the league has no published chances for that many
          lottery teams.
        * ``n_sims``.

    Raises:
        ValueError: If ``league_id`` is not ``"00"`` or ``"10"``.

    Example:
        The 2025-26 NBA as of the All-Star break::

            import datetime as dt
            from sportsdataverse.nba.nba_season_sim import nba_season_sim
            sim = nba_season_sim(2026, as_of_date=dt.date(2026, 2, 13))
            sim.select("team_id", "wins", "proj_wins", "p_playoffs", "p_pick_1").head()

        WNBA via ``league_id``::

            nba_season_sim(2025, as_of_date=dt.date(2025, 7, 1), league_id="10")

    See Also:
        * :func:`sportsdataverse.nba.nba_season_rules.nba_season_standings` -- the standings and
          tiebreakers each simulated season is ranked with
        * :func:`sportsdataverse.mbb.mbb_season_sim.mbb_season_sim` -- the college season sim
        * `hoopR <https://hoopR.sportsdataverse.org>`_ -- men's basketball (R)
        * `wehoop <https://wehoop.sportsdataverse.org>`_ -- women's basketball (R)
    """
    if league_id not in SIM_CONSTANTS:
        raise ValueError(f"league_id must be one of {sorted(SIM_CONSTANTS)}, got {league_id!r}")
    games, model, prior, season_games, cup = _load_inputs(season, as_of_date, league_id, cup_schedule=cup_schedule)
    out = simulate_pro_season(
        games.select(*_SIM_COLS).with_columns(pl.lit(season, dtype=pl.Int64).alias("season")),
        model,
        league_id=league_id,
        n_sims=n_sims,
        seed=seed,
        prior_records=prior,
        chances=chances,
        as_of_date=as_of_date,
        season_games=season_games,
        cup=cup,
    )
    return out.to_pandas() if return_as_pandas else out


def _records(games: pl.DataFrame) -> pl.DataFrame:
    """``team_id``, ``wins``, ``losses`` over the completed games of ``games`` (a never-played 0-0 is nobody's)."""
    done = games.filter(pl.col("home_pts") != pl.col("away_pts"))
    home_won = pl.col("home_pts") > pl.col("away_pts")
    sides = pl.concat(
        [
            done.select(pl.col("home_team_id").alias("team_id"), home_won.alias("won")),
            done.select(pl.col("away_team_id").alias("team_id"), (~home_won).alias("won")),
        ]
    )
    return sides.group_by("team_id").agg(
        pl.col("won").sum().cast(pl.Int64).alias("wins"), (~pl.col("won")).sum().cast(pl.Int64).alias("losses")
    )
