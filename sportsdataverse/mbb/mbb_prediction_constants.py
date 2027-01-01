"""Prediction-stack shared constants + validation metrics (league-agnostic).

Home of the small, dependency-light pieces every module in the MBB/WBB
prediction & tournament stack shares:

* **Validation metrics** (:func:`brier_score`, :func:`log_loss_score`,
  :func:`spearman_corr`, :func:`mae`, :func:`calibration_table`) used by the
  phase oracle/backtest gates.

Later phases extend this module with the per-league constants table
(``LEAGUE_CONSTANTS`` / :func:`get_constants`) and the as-of-date leakage
split (:func:`as_of_ratings_split`).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import NamedTuple

from sportsdataverse._common.metrics import (
    as_of_ratings_split as as_of_ratings_split,
    brier_score as brier_score,
    calibration_table as calibration_table,
    log_loss_score as log_loss_score,
    mae as mae,
    spearman_corr as spearman_corr,
)

__all__ = [
    "LEAGUE_CONSTANTS",
    "PREGAME_PROB_CALIBRATION",
    "PRESEASON_PRIOR",
    "LeagueConstants",
    "PreseasonPrior",
    "as_of_ratings_split",
    "brier_score",
    "calibration_table",
    "get_constants",
    "log_loss_score",
    "mae",
    "spearman_corr",
]


@dataclass(frozen=True)
class LeagueConstants:
    """Per-league fitted constants for the prediction & tournament stack.

    Algorithms in the stack are league-agnostic; every men's/women's-specific
    number lives here so a WBB caller is a by-reference shim plus this table
    (the same pattern ``wbb_rapm`` / ``wbb_ratings`` already use).

    Attributes:
        hfa: Home-court advantage in points (fitted on the 2024 backtest).
        margin_sd: Std. dev. of the game-margin residual (fitted on the 2024
            backtest; the Brier-minimizing sigma agrees to within 0.04).
        em_scale: Slope applied to the AdjEM difference when predicting a game
            margin. AdjEM is per-100-possessions, so a game margin scales by
            ~tempo/100 (~0.67); the fitted value is lower still because the
            as-of AdjEM estimate is noisy and the optimal predictive slope is
            attenuated (regression dilution). Fitted jointly with ``hfa``.
        avg_tempo: Mean possessions per 40 minutes of the 2024 season. The predictions use the season's own
            average (:func:`~sportsdataverse._common.ratings.season_pace`); this stands in when no league's
            worth of ratings is given.
        game_length: Mean minutes played over 40, overtime included (2015-2024): what takes expected
            possessions per 40 minutes to a real game's total.
        avg_efficiency: League baseline points per 100 possessions.
        quad_thresholds: NET-style quadrant opponent-rank upper bounds, keyed by
            venue (``home`` / ``neutral`` / ``away``) then ``q1`` / ``q2`` / ``q3``
            (Quad 4 is any opponent ranked worse than ``q3``).
        bubble_adj_em: AdjEM of a bubble-quality team on THIS engine's scale
            (mean of engine ranks 40-50 on the fit season) -- the WAB baseline.
        in_game_wp_artifact: Filename of the bundled in-game-WP coefficients under
            ``sportsdataverse/mbb/models`` (fitted + committed in Phase 3).
        home_edge: Home-court advantage in points per 100 possessions, for the code that adjusts per-100
            efficiencies (:attr:`rating_edge`). ``None`` uses ``hfa`` there, which is in points a game and so
            about a third too small; correcting it alone predicted slightly worse, so it is unset
            (``tools/models/college_home_edge/RESULT.md``).
    """

    hfa: float
    margin_sd: float
    em_scale: float
    avg_tempo: float
    game_length: float
    avg_efficiency: float
    quad_thresholds: dict[str, dict[str, int]]
    bubble_adj_em: float
    in_game_wp_artifact: str
    home_edge: float | None = None

    @property
    def rating_edge(self) -> float:
        """The home edge the ratings engine and the adjustment ledger take out of a game's net efficiency."""
        return float(self.hfa if self.home_edge is None else self.home_edge)


# NET quadrant opponent-rank upper bounds by venue (Quad 4 = worse than q3). The men's and
# women's committees use different ranges: NCAA, "Breaking down the NCAA Division I men's and
# women's basketball committees' selection criteria" (2025-03-05),
# https://www.ncaa.org/news/march-basketball/breaking-down-the-ncaa-division-i-mens-and-womens-basketball-committees-selection-criteria/
_NET_QUAD_THRESHOLDS: dict[str, dict[str, int]] = {
    "home": {"q1": 30, "q2": 75, "q3": 160},
    "neutral": {"q1": 50, "q2": 100, "q3": 200},
    "away": {"q1": 75, "q2": 135, "q3": 240},
}
_NET_QUAD_THRESHOLDS_WOMENS: dict[str, dict[str, int]] = {
    "home": {"q1": 25, "q2": 55, "q3": 90},
    "neutral": {"q1": 35, "q2": 65, "q3": 105},
    "away": {"q1": 45, "q2": 80, "q3": 130},
}

#: Regulation minutes, men and women.
GAME_MINUTES = 40

# Both leagues' hfa / margin_sd / em_scale / bubble_adj_em were
# fitted on their 2024 as-of-date backtests (``tools/models/mbb_prediction/fit_pregame.py``,
# joint least squares of actual margin on em_diff + non-neutral indicator;
# mens: 4,359 eligible games, womens: 4,133 with ``--league womens``; each
# iterated to a fixed point because the ratings engine reads hfa). On today's engine the script
# gives the women's values to 2e-4; the men's need the engine as it was at the fit (no zero-turnover game
# drop): today's men's fixed point is hfa 2.929, em_scale 0.5763, margin_sd 11.22.
# avg_tempo is the 2024 release's mean possessions per 40 minutes, overtime scaled out. Until 2026-12-16 it was
# 69.6255 / 71.8212, fit to make the mean expected total right on 2024 with overtime left in every tempo.
# Quad thresholds are the NCAA's published NET ranges, per league.
LEAGUE_CONSTANTS: dict[str, LeagueConstants] = {
    "mens": LeagueConstants(
        hfa=2.9281,
        margin_sd=11.2196,
        em_scale=0.5766,
        avg_tempo=68.368,
        game_length=1.0085,
        avg_efficiency=104.0,
        quad_thresholds=_NET_QUAD_THRESHOLDS,
        bubble_adj_em=20.394,
        in_game_wp_artifact="mbb_in_game_wp.ubj",
    ),
    "womens": LeagueConstants(
        hfa=2.6432,
        margin_sd=12.1716,
        em_scale=0.6230,
        avg_tempo=70.131,
        game_length=1.0062,
        avg_efficiency=95.0,
        quad_thresholds=_NET_QUAD_THRESHOLDS_WOMENS,
        bubble_adj_em=27.472,
        in_game_wp_artifact="wbb_in_game_wp.ubj",
    ),
}


class PreseasonPrior(NamedTuple):
    """The college preseason prior and the season sim's rating noise, per league.

    Attributes:
        regression: Multiplies a team's prior-season final AdjO / AdjD deviation from its
            ``target`` (1 carries it over in full, 0 starts everyone on the target).
        new_team_quantile: A program new to Division I starts at this quantile of last
            season's Division I AdjEM.
        weight: The prior's weight in pseudo-games: a team with ``g`` games so far is rated
            ``g / (g + weight)`` on this season and the rest on the prior.
        rating_sd: The season sim draws one AdjEM shift per team per simulated season,
            ``N(0, rating_sd ** 2 / (g + weight))``.
        target: What ``regression`` shrinks toward: ``"league"`` (the league average) or
            ``"conference"`` (the team's conference average last season, when that conference
            had at least :data:`~sportsdataverse._common.team_strength.CONFERENCE_MIN_TEAMS` rated
            Division I teams; otherwise, and for the independents, the league average).
    """

    regression: float
    new_team_quantile: float
    weight: float
    rating_sd: float
    target: str = "league"


#: Fit by ``tools/fit_preseason_prior.py`` (2026-11-03) on an as-of-date holdout: weekly cutoffs
#: from the first game (week 0 = preseason), the ratings through each cutoff scoring every later
#: Division I regular-season game (conference tournaments included) with the shipped game model
#: above. ``regression`` (0.1 grid) and ``weight`` (1..25 games) minimize TRAIN log loss; train
#: 2012-2020 and 2022 (2021, the COVID season, is not scored), holdout 2023-2026, scored once
#: against the engine with no prior (paired SE clustered by game):
#:
#: * men, league target (superseded for men 2026-12-03, below): 0.9 and 4 games. Train 0.65799 ->
#:   0.56140. Holdout weeks 0-6 0.72923 -> 0.58139 (-0.14784 +- 0.00298; week 0 0.658 -> 0.594,
#:   week 1 1.233 -> 0.586), the season 0.66815 -> 0.57985 (-0.08830 +- 0.00194). The shipped
#:   conference target, 0.8 and 4 games: weeks 0-6 0.57971 (-0.14952 +- 0.00295), the season
#:   0.57895 (-0.08920 +- 0.00190).
#: * women: 0.6 and 3 games. Train 0.97673 -> 0.55162. Holdout weeks 0-6 0.66675 -> 0.52260
#:   (-0.14415 +- 0.00298), the season 0.60485 -> 0.51926 (-0.08559 +- 0.00191).
#: * ``new_team_quantile``: the 24 programs in their first Division I season in the train years
#:   finished at a median 0.23 percentile of Division I AdjEM, in both leagues.
#: * ``rating_sd`` is 1.25 x the one-team single-game AdjEM noise the game model implies,
#:   ``margin_sd / (em_scale * sqrt 2)`` (13.76 men, 13.82 women): the multiplier (0..1.75 by
#:   0.25) minimizes the TRAIN CRPS of each team's remaining regular-season wins in a 400-season
#:   sim of the shift and game model. Holdout CRPS 1.375 -> 1.338 men, 1.303 -> 1.261 women;
#:   weeks 0-6 the 10-90% band covers 0.83 / 0.84 of final wins (0.65 / 0.65 with no shift).
#:   These were measured on the league-target prior; ``--target compare`` does not re-measure them.
#:   Widening a game's own margin sd instead did not help (train log loss flat, then worse).
#:
#: Men's ``target="conference"`` (owner-approved 2026-12-03). ``tools/fit_preseason_prior.py
#: --target compare`` (same seasons and protocol, with the independents rule and the Division I
#: centering; its ``--out`` is ``tests/fixtures/bb_college_season/preseason_prior_{mbb,wbb}.json``)
#: prefers it on train (log loss 0.56085 at ``regression`` 0.8 against the league target's 0.56140 at
#: 0.9). On the 2023-2026 holdout, scored before (not untouched), it is lower in every season,
#: -0.00090 overall (+- 0.00015 clustered by game; the four season means give a season-level SE of
#: 0.00021, t = -4.28 on 3 df, since a conference shifts all its teams together). On 2025 it costs a little elsewhere: NET agreement 0.9946 -> 0.9939 (gate
#: re-based with it), exact seeds 40 -> 39, seed MAE 0.585 -> 0.615, Feb-1 bid Brier 0.0626 -> 0.0634.
#: Women's keep ``"league"``. Their conference target also won that comparison (-0.00127 +- 0.00030 by
#: game, 0.00045 by season), but switched together with a refit ``k`` it did not pass the registered test
#: of 2026-12-25 (see ``PREGAME_PROB_CALIBRATION``).
PRESEASON_PRIOR: dict[str, PreseasonPrior] = {
    "mens": PreseasonPrior(regression=0.8, new_team_quantile=0.23, weight=4.0, rating_sd=17.2, target="conference"),
    "womens": PreseasonPrior(regression=0.6, new_team_quantile=0.23, weight=3.0, rating_sd=17.27),
}

#: The pregame projection's probability temperature ``k``: ``rated_home_prob = Phi(k * exp_home_margin
#: / margin_sd)``. It is applied only to
#: :func:`~sportsdataverse.mbb.mbb_pregame_projection.college_pregame_projections` (the
#: ``rated_priors`` table, and since #2167 the published pbp ``pregame_home_prob``, an in-game WP
#: feature), and only with the default preseason-prior blend it was fit on. ``prior_games=0`` or a
#: custom weight keeps the closed form. The margin, ``LEAGUE_CONSTANTS`` and ``mbb_predict_games`` do
#: not change.
#:
#: Pre-registered 2026-12-02 (the candidates, train and held-out seasons and the decision rule were written
#: down before any projection was built) and fit by ``tools/models/mbb_prediction/fit_pregame_calibration.py``.
#: The run's records are next to it: ``pregame_calibration_frozen.json`` (the train fit, committed before
#: scoring) and ``pregame_calibration_holdout.json`` (the one 2026 pass).
#:
#: * **Fit:** ``k`` minimizes pooled TRAIN log loss over the regular seasons 2015-2020 and 2022-2025, on
#:   the shipped projections with the prior blend. The ``k`` values were frozen and committed before
#:   one scoring pass on 2026.
#: * **The probability was under-confident.** It was not over-confident: the train calibration slope is
#:   1.13 for men and 1.17 for women, so ``k > 1`` sharpens it.
#: * **Women, 2026 held-out (5,585 games), adopted:** log loss 0.45485 -> 0.45133 (-0.0035, CR1 SE by game
#:   date 0.0008), Brier 0.15050 -> 0.14988, calibration slope 1.227 -> 1.040. All four pre-registered
#:   rules passed.
#: * **Men, 1.0 (unchanged):** the train fit ``k`` = 1.1352 did not pass the held-out rule (log loss
#:   -0.0009, SE 0.0007, not significant). The published probability stays the closed form.
#:
#: Caveats:
#:
#: * **The women's ``k`` reflects 2017 onward.** Women's per-season train slopes were 0.92 in 2015 and
#:   2016, then 1.19-1.32 from 2017 to 2025.
#: * **The women's home bias remains.** On 2026 the calibration intercept is -0.093 both before and after
#:   ``k``: home teams win less often than predicted, roughly 2 points of probability near 0.5. A
#:   temperature cannot fix an intercept. It points at the women's ``hfa`` (fit on 2024), which is a
#:   separate refit.
#: * **2026 was held out before.** It was also the holdout season for the preseason-prior and in-game-prior
#:   decisions. No parameter here was fit on it.
#:
#: Tested again 2026-12-25 on the conference-target prior, and nothing changed. The rule
#: (``tools/models/mbb_prediction/REFIT_PREREGISTRATION.md``) was written first; the test games are 2025-26
#: and the 2026-27 games through December 23, which no earlier fit had used. Records:
#: ``pregame_calibration_refit_{frozen,holdout}.json``.
#:
#: * **Men, ``k`` 1.1344 against 1.0:** log loss -0.0003 (SE 0.0006) over both seasons and +0.0011 (SE 0.0011)
#:   on 2026-27, where the closed form's calibration slope is already 1.02.
#: * **Women, conference target with ``k`` 1.1719 against league target with 1.1603:** log loss -0.0007
#:   (SE 0.0010) over both seasons: better on 2026-27 (-0.0066, SE 0.0021), worse on 2025-26 (+0.0018, SE
#:   0.0010). The rule asked for a clear gain over both.
PREGAME_PROB_CALIBRATION: dict[str, float] = {"mens": 1.0, "womens": 1.1603}


def get_constants(league: str) -> LeagueConstants:
    """Return the :class:`LeagueConstants` for a league.

    Args:
        league: Either ``"mens"`` or ``"womens"``.

    Returns:
        The league's :class:`LeagueConstants`.

    Raises:
        ValueError: If ``league`` is not a known key of ``LEAGUE_CONSTANTS``.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_prediction_constants import get_constants
            get_constants("mens").hfa
    """
    try:
        return LEAGUE_CONSTANTS[league]
    except KeyError:
        raise ValueError(f"Unknown league {league!r}; expected one of {sorted(LEAGUE_CONSTANTS)}") from None
