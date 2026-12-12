"""NFL ratings-and-market spine constants + validation metrics (compute-on-demand).

The single home for the spine's fitted constants (ridge lambda, HFA, margin
sigma, points-per-net, totals, prop shrinkage/priors), the shared validation
metric helpers (Brier / log-loss / Spearman / MAE / calibration table), and the
as-of-date leakage split. League-agnostic algorithms, league-specific
constants: no fitted number is hard-coded inside an algorithm module.
"""

from __future__ import annotations

import datetime as dt
import math
import warnings
from dataclasses import dataclass, field
from typing import Dict

import polars as pl
from sportsdataverse._common.metrics import (
    brier_score as brier_score,
    calibration_table as calibration_table,
    log_loss_score as log_loss_score,
    mae as mae,
    spearman_corr as spearman_corr,
)


@dataclass(frozen=True)
class RatingsConfig:
    """Knobs for the opponent-adjusted EPA ridge (model 1).

    ``ridge_lambda`` is fitted by ``tools/models/nfl_prediction/fit_ridge_lambda.py``,
    whose ``reproduce`` re-derives the original 2023 fit offline and whose ``run``
    scores the penalty walk-forward on 2006-2025 (``ridge_lambda_constants.json``
    beside it). The competitive-``wp`` window drops garbage-time plays before the
    ridge. ``fei_ridge_lambda`` is the drive-level fit's penalty, evaluated by
    ``tools/validation/nfl_fei_lambda_eval.py``.
    """

    # Fitted on one season: grid {25,50,100,200,400,800}, the mean over 2023 weeks 6-18 of the week's Spearman between
    # the as-of adj_net difference and the realized margin, argmax 25 (0.3297; surface 0.3204-0.3297).
    # tools/models/nfl_prediction/fit_ridge_lambda.py `reproduce` re-derives it from the committed fixtures
    # (tests/nfl/test_nfl_ridge_lambda_fit.py, which also checks every number below against
    # ridge_lambda_constants.json). Its `run` (2026-12-12; 2006-2025 and 2026 to date; ratings fit as nfl_ratings fits
    # them, from earlier weeks only) shows the 2023 choice was noise: per-season argmaxes span the whole grid, 9 of 20
    # at an edge (5 or 3200). Pooled, a heavier penalty predicts margins better: the walk-forward choice (400 for test
    # seasons 2011-2018, 1600 for 2019-2025; the penalty is chosen on earlier seasons only, but the home-field prior it
    # is fit with was tuned at 25 on seasons that overlap these) beats 25 on pregame MAE by 0.103 (95% CI 0.054-0.157,
    # 2,949 games; 11 of 15 seasons) and on log loss by 0.005 (95% CI 0.002-0.009, 2,942 decided games), but not on
    # calibration (ECE 0.0263 against 0.0256) or winner accuracy (winner accuracy 0.6281 against 0.6295). What the
    # penalty mostly changes is scale, not schedule adjustment: the slope of adj_net on unadjusted net EPA per play is
    # 0.89 before week 6 and 0.97 before the last week at 25, and 0.13 and 0.34 at 1600 (correlations 0.92-0.99 at
    # both), so a heavy penalty shrinks early-season ratings toward zero, in effect a pregame slope that grows with
    # games played. Given one pregame slope per games-played bucket, the gain falls to 0.043 (95% CI 0.004-0.081). The
    # value is not identified: MAE is flat from 400 to 3200 (10.51-10.52 against 10.61 at 25; 800 is lowest), and 1600
    # has the grid's worst ECE (ECE 0.0279). 2026 to date (130 games) shows no difference in MAE (MAE -0.03, CI -0.20 to
    # 0.11), and the probability metrics lean to 25 (log loss +0.005, CI -0.006 to 0.018; Brier 0.2227 against 0.2199);
    # both calibration slopes there (1.44 at 25, 1.51 at 1600) are outside the 0.75-1.35 sanity band. The decision rule
    # (self-reported as written before the first run) already moved off 25 on its pre-set grid and estimator (400; 0.088
    # (95% CI 0.042-0.136)); extending the grid to 3200 changed nothing, and the production estimator made it 800 on the
    # pre-set grid and 1600 on the extended one. It recommends 1600. NOT ADOPTED: 25 stays until the owner decides,
    # because a new value moves every published nfl_ratings_weekly vintage (a rebuild) and shrinks its adj_net to 0.13x
    # (week 6) and 0.34x (season end) of the per-play scale, NFL_CONSTANTS["modern"] is fit on these ratings at 25, and
    # the QB layer's pre-registered 2026 score uses the shipped spine as its baseline. adj_st_epa is not scored.
    ridge_lambda: float = 25.0
    min_competitive_wp: float = 0.05
    max_competitive_wp: float = 0.95
    # Penalty of the drive-level fit (`nfl_ratings.fei_ratings`), in drives; its own knob so a
    # re-tune of the play-level `ridge_lambda` does not move `fei_*`. Evaluated 2026-12-10 by
    # tools/validation/nfl_fei_lambda_eval.py on 2017-2022 (2023 is the gate season): grid 5-800,
    # no value differs from 25 by more than 2 SE (argmax 200, +0.0094 +/- 0.0138). 25 is kept:
    # it keeps ~88% of a full season's drive signal, so late-season levels read as EPA per
    # drive (a rank criterion cannot test that).
    fei_ridge_lambda: float = 25.0
    # Home-field shrinkage (`nfl_ratings` and the QB layer): each fit's home term is pulled toward
    # the games-weighted mean of the last `hfa_prior_seasons` full-season fits before the season
    # (`NFL_SEASON_HFA`), with a weight of `hfa_prior_games` games times
    # (1 - regular-season games played / scheduled) ** `hfa_prior_taper` (`hfa_prior_weight`):
    # exactly 0 once the last regular-season game is in, so final ratings are the free fit (owner,
    # NM-0306, 2026-12-11: "Taper to 0 by season end"); 0 games fits every vintage freely.
    # Chosen walk-forward by tools/validation/nfl_hfa_prior_eval.py (run 2026-12-11; tuning
    # 2002-2017, holdout 2018-2025; every regular-season vintage, weeks 2 to the wild card, plus
    # the full season): tuning play + drive RMSE falls as the weight grows and flattens (free
    # 0.30564; 99% of the grid's best gain at 0.30475), so the pick is the smallest weight
    # reaching it, 4096 games, with the best (seasons, taper) there: 3 seasons, taper 2. Above
    # 1024 games the RMSE spans 0.00002, so the weight is barely identified (98% picks 2048 /
    # taper 2, 99.5% picks 65536 / taper 4). The weight falls smoothly (2023: 3628 games after
    # week 1, 1024 at mid-season, 14 before week 18, 0 after it); the largest week-to-week move
    # of the holdout home term is 0.010 play / 0.026 drive (the free fit's own: 0.108 / 0.217).
    # Holdout, season-clustered t over 8 seasons: weeks 2-4 play Spearman with week-W home
    # margins +0.026 (t 2.7), drive +0.017 (t 2.0); drive RMSE -0.0031 (t -1.5), play +0.0003
    # (t 0.6); weeks 5-15 rho -0.004 vs the free fit (t -1.3 play, -1.6 drive) and -0.003 /
    # -0.004 vs an untapered 128-game prior (t -2.0 / -2.8); weeks 16 to the wild card
    # |t| <= 1.7; the full season equals the free fit. The RMSE target is the season's own free
    # fit, which favors the free fit. The holdout has been printed twice before: for an
    # untapered pick (128 games) and for a week-counted taper over sampled weeks (2048 games,
    # taper 0.1). The selection rule was fixed before the second; the taper definition and the
    # scored vintages then changed (a Saturday-game bug) and the pick was re-selected.
    hfa_prior_games: float = 4096.0
    hfa_prior_seasons: int = 3
    hfa_prior_taper: float = 2.0

    def __post_init__(self) -> None:
        if not (math.isfinite(self.hfa_prior_games) and self.hfa_prior_games >= 0) or self.hfa_prior_seasons < 0:
            raise ValueError(
                f"RatingsConfig: hfa_prior_games ({self.hfa_prior_games}) and hfa_prior_seasons "
                f"({self.hfa_prior_seasons}) must be finite and >= 0"
            )
        if not (math.isfinite(self.hfa_prior_taper) and self.hfa_prior_taper > 0):
            raise ValueError(f"RatingsConfig: hfa_prior_taper ({self.hfa_prior_taper}) must be finite and > 0")


#: Full-season home-field fit per season: ``(games, play_hfa, drive_hfa)``, where ``play_hfa`` is
#: :func:`~sportsdataverse.nfl.nfl_ratings.efficiency_ratings`' home-offense term (EPA per play) and
#: ``drive_hfa`` :func:`~sportsdataverse.nfl.nfl_ratings.fei_ratings`' (EPA per drive, +1 home / -1
#: road), each fit freely on the whole season (REG + POST) at the shipped penalties. Printed by
#: ``tools/validation/nfl_hfa_prior_eval.py`` (its first output); append each season once it ends,
#: or a later season's prior keeps reading the last rows here (``season_hfa_prior`` warns).
#: 2019 (-0.118) and 2020 (-0.116, no crowds) are the extreme drive rows: they pull the 2020-2023
#: priors (2021: -0.069, 2022: -0.085) and so the rebuilt 2020-2023 vintages; from 2024 on the
#: priors read 2021 and later (2026: +0.005).
NFL_SEASON_HFA: Dict[int, tuple[int, float, float]] = {
    1999: (258, 0.00378, 0.01869),
    2000: (257, -0.00948, -0.02475),
    2001: (259, 0.01683, 0.0122),
    2002: (267, 0.01031, 0.00538),
    2003: (267, 0.02092, 0.0617),
    2004: (267, 0.00072, 0.03593),
    2005: (267, 0.02514, 0.06837),
    2006: (267, -0.00462, -0.03552),
    2007: (267, 0.00188, 0.00915),
    2008: (267, 0.01438, 0.02431),
    2009: (267, 0.00746, 0.02439),
    2010: (267, -0.00839, -0.03411),
    2011: (267, 0.01023, 0.04379),
    2012: (267, -0.01438, -0.00574),
    2013: (267, 0.01736, 0.0352),
    2014: (267, 0.00831, -0.00811),
    2015: (267, -0.00049, -0.01635),
    2016: (267, 0.02475, 0.04056),
    2017: (267, 0.01885, 0.01438),
    2018: (267, 0.01505, 0.02685),
    2019: (267, -0.03461, -0.11843),
    2020: (269, -0.03238, -0.1158),
    2021: (285, -0.00555, -0.02446),
    2022: (284, 0.00525, 0.01211),
    2023: (285, 0.00556, 0.0348),
    2024: (285, -0.01271, -0.01743),
    2025: (285, -0.00157, -0.00159),
}


def season_hfa_prior(season: int, cfg: RatingsConfig) -> tuple[float, float] | None:
    """``(play, drive)`` home-field prior for ``season``: games-weighted mean of the prior fits.

    Uses the last ``cfg.hfa_prior_seasons`` seasons of :data:`NFL_SEASON_HFA` before
    ``season`` (never ``season`` itself or later), so a vintage of season ``s`` sees only
    seasons that had ended. A season past the table's last row reads the table's last
    ``hfa_prior_seasons`` rows, so append each season to :data:`NFL_SEASON_HFA` once it ends.

    Args:
        season: The season being rated.
        cfg: Supplies ``hfa_prior_games`` and ``hfa_prior_seasons``.

    Returns:
        ``(play_hfa, drive_hfa)``: home-offense EPA per play and home-field EPA per drive,
        or ``None`` when there is no earlier season (1999) or shrinkage is off
        (``hfa_prior_games == 0`` or ``hfa_prior_seasons == 0``).

    Example:
        Quick start::

            from sportsdataverse.nfl.nfl_prediction_constants import RatingsConfig, season_hfa_prior
            play_prior, drive_prior = season_hfa_prior(2023, RatingsConfig())
    """
    if cfg.hfa_prior_games <= 0 or cfg.hfa_prior_seasons <= 0:
        return None
    rows = [v for yr, v in sorted(NFL_SEASON_HFA.items()) if yr < season][-cfg.hfa_prior_seasons :]
    if not rows:
        return None
    if NFL_SEASON_HFA and season - max(NFL_SEASON_HFA) > 1:
        warnings.warn(
            f"NFL_SEASON_HFA ends at {max(NFL_SEASON_HFA)}: season {season}'s home-field prior skips the "
            f"seasons since; append them (tools/validation/nfl_hfa_prior_eval.py prints the rows)",
            stacklevel=2,
        )
    games = sum(g for g, _, _ in rows)
    return sum(g * p for g, p, _ in rows) / games, sum(g * d for g, _, d in rows) / games


def nfl_regular_season_weeks(season: int) -> int:
    """Weeks in ``season``'s NFL regular season (1999 on): 18 from 2021 (the 17-game schedule), 17 before."""
    return 18 if season >= 2021 else 17


#: Regular-season games nflverse schedules that never kicked off (2022 week 17 BUF-CIN, cancelled).
_NFL_CANCELLED_GAMES = {2022: 1}


def nfl_regular_season_games(season: int) -> int:
    """Regular-season games ``season`` holds (1999 on): teams x games per team / 2, less cancelled games.

    31 teams through 2001, 32 from 2002; 16 games a team through 2020, 17 from 2021. Matches the
    nflverse schedule of every season 1999-2025 (2022: 271).
    """
    teams = 31 if season < 2002 else 32
    per_team = 17 if season >= 2021 else 16
    return teams * per_team // 2 - _NFL_CANCELLED_GAMES.get(season, 0)


def hfa_prior_weight(season: int, games_played: int, cfg: RatingsConfig) -> float:
    """Games of weight the home-field prior carries once ``games_played`` regular-season games are in.

    ``hfa_prior_games * (1 - games_played / games) ** hfa_prior_taper``, with ``games`` from
    :func:`nfl_regular_season_games`: exactly 0 once the last regular-season game is in, so that
    fit, and every later one, is the free fit. Counting games rather than weeks, a Thursday or
    Saturday game moves the weight by one game, not one week.

    Args:
        season: The season being rated.
        games_played: Regular-season games the fit holds; a fit holding postseason games has
            played them all.
        cfg: Supplies ``hfa_prior_games`` and ``hfa_prior_taper``.

    Returns:
        The weight in games, from ``hfa_prior_games`` (no game played) down to 0.0.

    Example:
        Quick start::

            from sportsdataverse.nfl.nfl_prediction_constants import RatingsConfig, hfa_prior_weight
            hfa_prior_weight(2023, 16, RatingsConfig())  # after week 1's 16 games
    """
    left = max(0.0, 1.0 - games_played / nfl_regular_season_games(season))
    return cfg.hfa_prior_games * left**cfg.hfa_prior_taper


@dataclass(frozen=True)
class PredictConfig:
    """Closed-form pregame constants (model 2), one row per era.

    Fitted on the committed 2023 backtest fixtures; ``reproduce`` in
    ``tools/models/nfl_prediction/fit_pregame.py`` re-derives every value
    (``tests/nfl/test_nfl_pregame_fit.py`` asserts it).
    """

    hfa: float
    margin_sd: float
    points_per_net: float
    avg_total: float
    total_scale: float


@dataclass(frozen=True)
class PropConfig:
    """Empirical-Bayes prop-projection constants (model 3), one row per era.

    ``shrink_*`` are the EB kappas per stat family; ``pos_priors`` maps
    position -> stat -> league prior; ``proj_sds`` maps projected stat ->
    residual standard deviation (used for ``p_over``). Seeds are league
    per-game averages; the fitted values were produced by
    ``dev/nfl_prediction/fit_props.py``, a script that is lost (never
    committed), so they are recorded but not reproducible.
    """

    shrink_pass: float
    shrink_rush: float
    shrink_rec: float
    pos_priors: Dict[str, Dict[str, float]] = field(default_factory=dict)
    proj_sds: Dict[str, float] = field(default_factory=dict)


@dataclass(frozen=True)
class QBLayerConfig:
    """Starting-QB layer constants (the opt-in layer on model 2), one row per era.

    ``k`` is the shrinkage weight in dropbacks; ``league`` and ``replacement`` are
    the two priors in EPA per dropback (``replacement`` for a QB with fewer than
    ``new_qb_dropbacks`` career dropbacks); ``gamma`` scales the rating shift (1 =
    full pass-through); ``p_start`` maps the expected starter's final injury-report
    status (``none`` / ``Questionable`` / ``Doubtful`` / ``Out``) to the chance he
    starts. All are fitted by ``tools/models/nfl_prediction/fit_qb_layer.py`` on
    seasons 2015-2025 and mirrored in ``qb_layer_constants.json`` beside it.
    """

    k: float
    gamma: float
    league: float
    replacement: float
    p_start: dict[str, float] = field(default_factory=dict)
    new_qb_dropbacks: int = 100
    history_start_season: int = 2006


NFL_CONSTANTS: Dict[str, PredictConfig] = {
    # Re-derived by `fit_pregame.py reproduce` (tools/models/nfl_prediction/) from the 2023 as-of backtest
    # (weeks 5-18, 208 games, committed fixtures, efficiency_ratings as of each week): OLS margin ~ points_per_net
    # * net_diff + hfa * (1 - neutral); margin_sd = residual std; OLS total ~ avg_total + total_scale * matchup_sum.
    # `fit_pregame.py run` refits these on 2006-2025 walk-forward (pregame_constants.json "spine"); the refit is
    # reported, not adopted: QB_LAYER_CONSTANTS are pre-registered against these values for one 2026 score.
    "modern": PredictConfig(
        hfa=3.1221,
        margin_sd=13.0233,
        points_per_net=23.3595,
        avg_total=43.2027,
        total_scale=4.6833,
    ),
}

#: Game on Paper's NFL pregame projection, fit for ITS input: the team summaries' season-to-date ``net_adj_epa``
#: (nfl-data stage 06), not ``adj_net``. margin = slope_by_games[k] * (home - away) + hfa_points off neutral sites,
#: where ``k`` is the smaller of the two teams' ``valid_games`` and each key is an inclusive "lo-hi" range;
#: P(home win) = Phi(margin / win_prob_sd), a scale fit by maximum likelihood on the winners, the estimator for a win
#: probability. On the margin's residual SD (13.64) the walk-forward calibration slope was 1.15 (timid); on this one it
#: is 1.04. Log loss barely moves (-0.0005, 95% CI -0.0015 to 0.0006): the case is calibration. No projection below 4 games: on 2-3 the rating's slope drifted too
#: far across seasons to fit (see ``MIN_PRIOR_GAMES`` in the script). From ``fit_pregame.py run`` ("summaries" in
#: pregame_constants.json, which tests/nfl/test_nfl_pregame_fit.py pins these to): every season 2006-2025, 4,130
#: games with both teams on 4+ earlier games; walk-forward 2011-2025 MAE 10.44 vs the closing spread's 10.00.
#: Serving contract: the fit pairs each game with the summaries as of its week's start (regular-season plays of
#: earlier weeks only). Apply it to the table as published before the game; the nightly table already holds any
#: game played since, so a finished game's page or a past season's row is not a pregame projection.
NFL_SUMMARY_PREDICTION: dict = {
    "slope_by_games": {"4-5": 17.9739, "6-8": 22.5217, "9-99": 29.541},
    "hfa_points": 2.1231,
    "win_prob_sd": 12.7683,
}

PROP_CONSTANTS: Dict[str, PropConfig] = {
    # LOST SCRIPT: dev/nfl_prediction/fit_props.py was never committed to any branch and is not on disk,
    # so this value cannot be re-derived from the repository (docs/docs/architecture/model-lineage.md).
    # Fitted by dev/nfl_prediction/fit_props.py on player_stats_2023.parquet:
    # priors = 2023 league per-game / per-opportunity means by position;
    # kappas = argmin of as-of next-week MAE over the plan grid {2,3,4,5,6,8,10}
    # (all three families argmin at 2; a sub-grid probe to 0.25 is shallowly
    # monotone, <1.3% MAE spread, so the grid edge is kept for prior
    # robustness on unseen small-sample players);
    # proj_sds = std of as-of full-projection residuals (2023 weeks 6-18).
    "modern": PropConfig(
        shrink_pass=2.0,
        shrink_rush=2.0,
        shrink_rec=2.0,
        pos_priors={
            "QB": {
                "attempts": 27.8406,
                "ypa": 7.0317,
                "pass_td_rate": 0.0412,
                "carries": 3.4812,
                "ypc": 4.2007,
                "rush_td_rate": 0.0479,
                "targets": 0.0116,
                "ypt": 1.5,
                "rec_td_rate": 0.0,
            },
            "RB": {
                "attempts": 0.0043,
                "ypa": 6.8333,
                "pass_td_rate": 0.6667,
                "carries": 8.722,
                "ypc": 4.1511,
                "rush_td_rate": 0.0286,
                "targets": 2.3849,
                "ypt": 5.5341,
                "rec_td_rate": 0.0275,
            },
            "WR": {
                "attempts": 0.0082,
                "ypa": 6.0,
                "pass_td_rate": 0.1579,
                "carries": 0.2076,
                "ypc": 5.9689,
                "rush_td_rate": 0.0498,
                "targets": 4.708,
                "ypt": 7.9712,
                "rec_td_rate": 0.0467,
            },
            "TE": {
                "attempts": 0.0116,
                "ypa": 6.3846,
                "pass_td_rate": 0.0769,
                "carries": 0.0954,
                "ypc": 4.1121,
                "rush_td_rate": 0.0374,
                "targets": 3.5526,
                "ypt": 7.3121,
                "rec_td_rate": 0.0479,
            },
        },
        proj_sds={"passing_yards": 87.8214, "rushing_yards": 28.2207, "receiving_yards": 29.0178},
    ),
}


def get_constants(era: str = "modern") -> PredictConfig:
    """Return the pregame prediction constants for an era.

    Args:
        era: Era key in ``NFL_CONSTANTS`` (currently only ``"modern"``).

    Returns:
        The frozen :class:`PredictConfig` for that era.

    Raises:
        ValueError: If ``era`` is not a known key.

    Example:
        Quick start::

            from sportsdataverse.nfl.nfl_prediction_constants import get_constants
            cfg = get_constants("modern")
            print(cfg.hfa)
    """
    if era not in NFL_CONSTANTS:
        raise ValueError(f"Unknown era {era!r}; known: {sorted(NFL_CONSTANTS)}")
    return NFL_CONSTANTS[era]


def get_prop_constants(era: str = "modern") -> PropConfig:
    """Return the player-prop projection constants for an era.

    Args:
        era: Era key in ``PROP_CONSTANTS`` (currently only ``"modern"``).

    Returns:
        The frozen :class:`PropConfig` for that era.

    Raises:
        ValueError: If ``era`` is not a known key.

    Example:
        Quick start::

            from sportsdataverse.nfl.nfl_prediction_constants import get_prop_constants
            cfg = get_prop_constants("modern")
            print(cfg.shrink_pass)
    """
    if era not in PROP_CONSTANTS:
        raise ValueError(f"Unknown era {era!r}; known: {sorted(PROP_CONSTANTS)}")
    return PROP_CONSTANTS[era]


def as_of_ratings_split(
    results: pl.DataFrame,
    cutoff_date: dt.date,
    *,
    date_col: str = "gameday",
) -> pl.DataFrame:
    """Return only rows strictly before ``cutoff_date`` (the leakage boundary).

    Every predictive backtest rates a game using only games strictly earlier
    than that game's date — same-day and later rows are excluded.

    Args:
        results: Frame with a date column (e.g. the results fixture).
        cutoff_date: Exclusive upper bound.
        date_col: Name of the date column (default ``"gameday"``).

    Returns:
        pl.DataFrame: The strict ``date < cutoff_date`` subset.

    Example:
        Quick start::

            import datetime as dt
            import polars as pl
            from sportsdataverse.nfl.nfl_prediction_constants import as_of_ratings_split
            past = as_of_ratings_split(results, dt.date(2023, 11, 1))
    """
    return results.filter(pl.col(date_col) < cutoff_date)


# Fitted by tools/models/nfl_prediction/fit_qb_layer.py on regular seasons 2015-2025 (careers from 2006);
# the same numbers, with the fit's counts and profiles, are in tools/models/nfl_prediction/qb_layer_constants.json.
QB_LAYER_CONSTANTS: dict[str, QBLayerConfig] = {
    # k: grid argmin of the dropback-weighted next-game error (regular-season QB-games, 5+ dropbacks);
    # gamma: no-intercept least squares of (result - base margin) on the realized-starter shift, weeks 5-18,
    # 2,197 games, season-week clustered SE 0.30; p_start: share of team-games the previous-game starter
    # started, by his final report status (n = 5102 / 179 / 27 / 130).
    "modern": QBLayerConfig(
        k=150.0,
        gamma=2.2679,
        league=0.05172,
        replacement=-0.07467,
        p_start={"Doubtful": 0.0741, "Out": 0.0231, "Questionable": 0.5978, "none": 0.9343},
    ),
}


def get_qb_layer_constants(era: str = "modern") -> QBLayerConfig:
    """Return the starting-QB layer constants for an era.

    Args:
        era: Era key in ``QB_LAYER_CONSTANTS`` (currently only ``"modern"``).

    Returns:
        The frozen :class:`QBLayerConfig` for that era.

    Raises:
        ValueError: If ``era`` is not a known key.

    Example:
        Quick start::

            from sportsdataverse.nfl.nfl_prediction_constants import get_qb_layer_constants
            cfg = get_qb_layer_constants("modern")
            print(cfg.k, cfg.gamma)
    """
    if era not in QB_LAYER_CONSTANTS:
        raise ValueError(f"Unknown era {era!r}; known: {sorted(QB_LAYER_CONSTANTS)}")
    return QB_LAYER_CONSTANTS[era]
