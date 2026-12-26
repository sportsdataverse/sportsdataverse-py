"""NHL/PWHL player-impact shared constants, metrics, and the ridge solver (league-agnostic).

Single home for the ``LEAGUE_CONSTANTS`` table (danger-zone geometry, ``goals_per_win``,
replacement levels, RAPM lambda grid, GSAx baseline, PP/PK league rates, faceoff/penalty
goal weights) plus the metric/solver helpers shared by every player-impact model
(``nhl_xg``, ``nhl_gsax``, ``nhl_rapm``, ``nhl_unit_ratings``, ``nhl_special_teams``,
``nhl_war``) and their PWHL by-reference shims.

The design boundary this module encodes: the *math* (weighted-ridge RAPM, xG feature
recipe, GAR->WAR conversion) is league-agnostic; only the *fitted constants* differ
between the NHL and the PWHL. Every engine function takes a ``league`` argument backed
by ``LEAGUE_CONSTANTS[league]`` -- see the CFB/NFL and MBB/WBB model splits for the same
pattern.

Example:
    Quick start::

        from sportsdataverse.nhl.nhl_player_impact_constants import get_constants
        cfg = get_constants("nhl")
        print(cfg.goals_per_win)
"""

from __future__ import annotations

import os
import warnings
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

import numpy as np
import scipy.sparse as sp
from scipy.sparse.linalg import MatrixRankWarning, spsolve
from sportsdataverse._common.metrics import (
    calibration_table as calibration_table,
    spearman_corr as spearman_corr,
)

__all__ = [
    "ImpactConfig",
    "LEAGUE_CONSTANTS",
    "get_constants",
    "booster_cache_dir",
    "NHL_TEAM_FULLNAME_TO_ABBR",
    "team_fullname_to_abbr",
    "spearman_corr",
    "calibration_table",
    "weighted_ridge",
]


@dataclass(frozen=True)
class ImpactConfig:
    """League-specific constants consumed by every player-impact engine function.

    Attributes:
        goals_per_win: goals-per-win denominator for GAR->WAR (a seeded value until it is
            fitted from NHL team wins vs goal differential).
        replacement_ev_off: EV xGF/60 of a unit of five replacement-level skaters (a TEAM
            on-ice rate, not a RAPM coefficient; see ``replacement_rapm``).
        replacement_ev_def: EV xGA/60 allowed by a unit of five replacement-level skaters.
        league_xg_rate_ev: league-average even-strength xG rate (per 60), the level the two
            replacement rates are measured against.
        league_xg_rate_pp: league-average power-play xGF rate (per 60).
        league_xg_rate_pk: league-average penalty-kill xGA rate (per 60).
        rapm_lambda_grid: candidate ridge penalties for the skater RAPM CV.
        penalty_goal_weight: goals-per-(penalty drawn - taken) conversion.
        faceoff_goal_weight: goals-per-(faceoff win - 0.5) conversion.
        rink_x_goal_line: absolute rink x-coordinate of the goal line (feet), used by the
            shot-geometry expansion.
        danger_high: ``{"max_distance": float, "max_angle": float}`` band for "high" danger.
        danger_medium: same shape, wider band for "medium" danger; outside both -> "low".
        xg_booster_league: which league's published boosters back this league's ``nhl_xg``
            scoring (the PWHL borrows the NHL boosters -- a documented approximation).
    """

    goals_per_win: float
    replacement_ev_off: float
    replacement_ev_def: float
    league_xg_rate_ev: float
    league_xg_rate_pp: float
    league_xg_rate_pk: float
    # Whole-game 5-fold CV picks from this grid. NHL 5v5 (the WAR and line-rating fits), 2023-2026: 40000 every
    # season; all situations (2024): 1000. PWHL 5v5, 2025 and 2026: 40000; all situations: 20000. The old top, 5000,
    # was the grid's edge at 5v5: against the following season's 5v5 results its ratings were twice too spread out
    # (slope 0.42-0.49; 0.81-0.88 at 40000). The two replacement rates are fitted at the selected penalty: refit them after a grid change.
    rapm_lambda_grid: list[float] = field(
        default_factory=lambda: [100.0, 1000.0, 5000.0, 10000.0, 20000.0, 40000.0, 80000.0]
    )
    penalty_goal_weight: float = 0.18
    faceoff_goal_weight: float = 0.02
    rink_x_goal_line: float = 89.0
    danger_high: dict = field(default_factory=lambda: {"max_distance": 20.0, "max_angle": 30.0})
    danger_medium: dict = field(default_factory=lambda: {"max_distance": 40.0, "max_angle": 55.0})
    xg_booster_league: str = "nhl"

    def replacement_rapm(self) -> tuple[float, float]:
        """Replacement level on the skater-RAPM scale: ``(offense, defense)`` in xG/60.

        The 5v5 fit ``nhl_skater_war`` uses (``nhl_skater_rapm(strength_states=["5v5"])``)
        gives each skater a coefficient relative to the design's intercept (about the
        league-average rate; home ice is its own column), additive over the five skaters
        on ice, with defense signed so that positive means suppression. The replacement
        rates are team on-ice levels, so each skater's share of the unit's gap to the
        league average is a fifth of it. For the NHL both rates are fitted from the
        replacement pool's own RAPM (``tools/fit_nhl_replacement_level.py``), so the pool as
        a whole earns zero EV GAR; the PWHL's come from ``tools/fit_pwhl_impact_rates.py``.

        Returns:
            ``((replacement_ev_off - league_xg_rate_ev) / 5,
            (league_xg_rate_ev - replacement_ev_def) / 5)``; both negative for a
            below-average replacement unit.

        Example:
            Quick start::

                from sportsdataverse.nhl.nhl_player_impact_constants import get_constants
                off, dfn = get_constants("nhl").replacement_rapm()  # (-0.038, -0.018)
        """
        return (
            (self.replacement_ev_off - self.league_xg_rate_ev) / 5.0,
            (self.league_xg_rate_ev - self.replacement_ev_def) / 5.0,
        )


# `goals_per_win` for the NHL is the fitted output of
# `dev/nhl_player_impact/fit_goals_per_win.py`: OLS `wins = a + b*goal_diff`
# over every team's full 2024-25 regular season, `goals_per_win = 1/b = 6.596` -- run
# 2026-07-08, consistent with the widely-published NHL rule-of-thumb range (~6-6.5,
# Perry/EvolvingHockey, MoneyPuck). NOTE: the fit groups by `load_nhl_schedule`'s
# team NAME, which is the LOCATION ("New York", "Los Angeles"), so the Rangers and
# Islanders collapse into one "New York" row -> 31 rows for 32 teams. Benign for a
# goals-per-win slope (both NY teams' goal-diff/wins just sum into one point) and it
# doesn't move 6.596; not worth an id-keyed rewrite of a one-shot dev fit. The EV replacement
# levels and the special-teams rates below are fitted too, each citing its tool.
LEAGUE_CONSTANTS: dict[str, ImpactConfig] = {
    "nhl": ImpactConfig(
        goals_per_win=6.596,
        # Fitted by `tools/fit_nhl_replacement_level.py` (2026-12-24) on the published xG: league =
        # pooled 5v5 xGF/60 per team, 2.698 / 2.510 / 2.430 / 2.564 (2022-23..2025-26), mean 2.550;
        # the replacement pool (skaters below the top 18 * n_teams by 5v5 TOI, league-wide) has
        # TOI-weighted RAPM off -0.038 / -0.035 / -0.037 / -0.045 and def -0.018 / -0.019 / -0.023 /
        # -0.015 at the selected penalty (40000 every season), means -0.0384 / -0.0185, so rep_off =
        # league + 5 * off = 2.36 and rep_def = league - 5 * def = 2.64. At the old grid's 5000 the same
        # pools read -0.034 / -0.098, five times the defense. Refit after every xG retrain, every rebuild
        # of the play-by-play or shift files, and every change to `build_stints`, the RAPM or its grid.
        replacement_ev_off=2.36,
        replacement_ev_def=2.64,
        league_xg_rate_ev=2.55,
        # Fitted by `tools/fit_nhl_special_teams_rates.py` (2026-12-24) on the published xG and the
        # stints that keep eventless intervals and drop a strength no event explains: pooled PP
        # xGF/60 per season 4.911 / 5.190 / 4.760 / 5.068 (2022-23..2025-26), mean 4.982. One number
        # for both: the PP's shots are the PK's shots against. Was 4.99 (2026-11-17) on the files
        # before the December rebuild, 4.77 before the skater-count guard, 5.91 on stints that
        # dropped eventless time, before that a 6.2 seed. Refit after every xG retrain. A pooled
        # mean, so one season's league PP value need not sum to zero, and it is on the published
        # boosters' scale: a caller passing its own xG (`xg_scored=True`) compares against a rate
        # of another model.
        league_xg_rate_pp=4.98,
        league_xg_rate_pk=4.98,
        xg_booster_league="nhl",
    ),
    "pwhl": ImpactConfig(
        goals_per_win=6.0,  # a seed
        # Fitted by `tools/fit_pwhl_impact_rates.py` (2026-12-24) on 2024-25 and 2025-26 (102 and 133 games), each
        # season on its own fitted xG and the strength replayed from the penalties: 5v5 xGF/60 per team 1.982 /
        # 1.856, mean 1.919; PP xGF/60 6.158 / 5.639, mean 5.899; the pool (25 of 139 skaters, 37 of 189) has RAPM off
        # -0.020 / 0.002 and def -0.064 / -0.025 (penalty 40000 both times), means -0.0087 / -0.0442. The seeds were
        # 2.1, 5.4 and 1.6 / 2.2 (-0.100 / -0.020).
        replacement_ev_off=1.88,
        replacement_ev_def=2.14,
        league_xg_rate_ev=1.92,
        league_xg_rate_pp=5.90,
        league_xg_rate_pk=5.90,
        xg_booster_league="nhl",  # PWHL has no PWHL-trained xG model -- borrows NHL boosters.
    ),
}

# The NHL rates that sit on the xG scale, for shots scored by ``nhl_shot_quality`` (``xg_model="v2"``). It scores every
# unblocked shot and rates some differently, so its league totals are not ``nhl_xg``'s. Fitted 2026-12-24 by the same two
# tools with ``--xg-model v2`` (model version 2026-12-24; refit if the released files differ) on 2022-23..2025-26: league
# EV 2.656 / 2.610 / 2.542 / 2.606, mean 2.604; pool RAPM off -0.041 / -0.044 / -0.042 / -0.050 and def -0.013 /
# -0.019 / -0.019 / -0.013 (penalty 40000 every season), means -0.0446 / -0.0160; PP 5.049 / 5.038 / 4.892 / 5.030,
# mean 5.002.
_NHL_V2 = replace(
    LEAGUE_CONSTANTS["nhl"],
    replacement_ev_off=2.38,
    replacement_ev_def=2.68,
    league_xg_rate_ev=2.60,
    league_xg_rate_pp=5.00,
    league_xg_rate_pk=5.00,
)

#: The shot model each league's impact functions use unless told otherwise.
DEFAULT_XG_MODEL = {"nhl": "v2", "pwhl": "v1"}


def get_constants(league: str, xg_model: str | None = None) -> ImpactConfig:
    """Return the ``ImpactConfig`` for ``league``.

    Args:
        league: ``"nhl"`` or ``"pwhl"``.
        xg_model: the shot model the ``xg`` comes from: ``"v1"`` (``nhl_xg``) or ``"v2"`` (``nhl_shot_quality``, NHL
            only). It moves the league and replacement rates, which are on the model's scale. ``None`` is the
            league's default model: ``"v2"`` for the NHL, ``"v1"`` for the PWHL.

    Returns:
        The league's ``ImpactConfig``.

    Raises:
        ValueError: ``league`` is not a registered key of ``LEAGUE_CONSTANTS``, or it has no ``xg_model`` rates.

    Example:
        Quick start::

            from sportsdataverse.nhl.nhl_player_impact_constants import get_constants
            cfg = get_constants("pwhl")
            print(cfg.xg_booster_league)  # "nhl" -- the borrowed-booster caveat
    """
    if league not in LEAGUE_CONSTANTS:
        raise ValueError(f"Unknown league {league!r}; expected one of {sorted(LEAGUE_CONSTANTS)}")
    if xg_model is None:
        xg_model = DEFAULT_XG_MODEL[league]
    if xg_model == "v1":
        return LEAGUE_CONSTANTS[league]
    if xg_model == "v2" and league == "nhl":
        return _NHL_V2
    raise ValueError(f"No {xg_model!r} shot model for {league!r}; expected 'v1', or 'v2' for the NHL")


def booster_cache_dir(override: str | Path | None = None) -> Path:
    """Resolve the local cache directory for the downloaded ``nhl_xg_models`` boosters.

    Precedence: explicit ``override`` argument > ``NHL_XG_MODEL_DIR`` env var >
    ``~/.cache/nhl_xg_models``.

    Args:
        override: an explicit directory (e.g. a committed test-fixture dir); wins over
            the env var when given.

    Returns:
        The resolved ``pathlib.Path`` (not created here -- ``ensure_xg_models`` creates
        it on first download).

    Example:
        Quick start::

            from sportsdataverse.nhl.nhl_player_impact_constants import booster_cache_dir
            d = booster_cache_dir()
    """
    if override is not None:
        return Path(override)
    env = os.environ.get("NHL_XG_MODEL_DIR")
    if env:
        return Path(env)
    return Path.home() / ".cache" / "nhl_xg_models"


# ---------------------------------------------------------------------------
# Team full-name <-> abbreviation crosswalk.
#
# `load_nhl_pbp_full` carries team identity as `event_team_abbr` / `home_abbr` /
# `away_abbr`; `load_nhl_shifts` carries team identity as the full display name
# (`event_team`, e.g. "Buffalo Sabres"). The stint builder must join xG events (keyed
# by abbr) against shift stints (keyed by full name), so this static crosswalk is the
# join-key bridge. Static (not network-fetched) by design -- same pattern as
# `nfl/datasets.py::team_abbr_mapping`.
# ---------------------------------------------------------------------------
NHL_TEAM_FULLNAME_TO_ABBR: dict[str, str] = {
    "Anaheim Ducks": "ANA",
    "Arizona Coyotes": "ARI",
    "Boston Bruins": "BOS",
    "Buffalo Sabres": "BUF",
    "Calgary Flames": "CGY",
    "Carolina Hurricanes": "CAR",
    "Chicago Blackhawks": "CHI",
    "Colorado Avalanche": "COL",
    "Columbus Blue Jackets": "CBJ",
    "Dallas Stars": "DAL",
    "Detroit Red Wings": "DET",
    "Edmonton Oilers": "EDM",
    "Florida Panthers": "FLA",
    "Los Angeles Kings": "LAK",
    "Minnesota Wild": "MIN",
    "Montreal Canadiens": "MTL",
    "Montréal Canadiens": "MTL",
    "Canadiens Montreal": "MTL",  # 82 games of 2009-10
    "Nashville Predators": "NSH",
    "New Jersey Devils": "NJD",
    "New York Islanders": "NYI",
    "New York Rangers": "NYR",
    "Ottawa Senators": "OTT",
    "Philadelphia Flyers": "PHI",
    "Pittsburgh Penguins": "PIT",
    "San Jose Sharks": "SJS",
    "Seattle Kraken": "SEA",
    "St. Louis Blues": "STL",
    "St Louis Blues": "STL",
    "Tampa Bay Lightning": "TBL",
    "Toronto Maple Leafs": "TOR",
    "Utah Hockey Club": "UTA",
    "Utah Mammoth": "UTA",
    "Vancouver Canucks": "VAN",
    "Vegas Golden Knights": "VGK",
    "Washington Capitals": "WSH",
    "Winnipeg Jets": "WPG",
    # Historical / relocated identities that may appear in older shift captures.
    "Atlanta Thrashers": "ATL",
    "Phoenix Coyotes": "PHX",
}


def team_fullname_to_abbr(name: str) -> str | None:
    """Map an NHL full team display name to its abbreviation, or ``None`` if unknown.

    Args:
        name: a full team display name as it appears in ``load_nhl_shifts``'s
            ``event_team`` column (e.g. ``"Buffalo Sabres"``).

    Returns:
        The team abbreviation matching ``load_nhl_pbp_full``'s ``event_team_abbr`` /
        ``home_abbr`` / ``away_abbr`` convention, or ``None`` for an unmapped name.

    Example:
        Quick start::

            from sportsdataverse.nhl.nhl_player_impact_constants import team_fullname_to_abbr
            team_fullname_to_abbr("Buffalo Sabres")  # "BUF"
    """
    return NHL_TEAM_FULLNAME_TO_ABBR.get(name)


def weighted_ridge(X: Any, y: np.ndarray, w: np.ndarray, lam: float) -> np.ndarray:
    """Solve the weighted ridge normal equations ``(X'WX + lam*I)^-1 X'Wy``.

    Dense path (``numpy.linalg.solve``) for small/dense ``X``; a direct sparse solve
    (``scipy.sparse.linalg.spsolve``) for ``scipy.sparse`` ``X`` (the skater-RAPM design
    matrix, ~thousands of columns). Both are exact to rounding, so another implementation
    (fastRhockey's R port) can match the coefficients.

    Args:
        X: design matrix, dense ``numpy.ndarray`` or any ``scipy.sparse`` matrix.
        y: response vector.
        w: nonnegative observation weights (e.g. stint duration in seconds).
        lam: ridge penalty; with ``lam > 0`` and ``w >= 0`` the system is positive definite.

    Returns:
        numpy.ndarray: the coefficients, length ``X.shape[1]``.

    Raises:
        numpy.linalg.LinAlgError: the system is singular (for example ``lam=0`` with a
            rank-deficient ``X``), on both paths; on the sparse path also when ``y`` or ``w`` holds
            a non-finite value.

    See Also:
        fastRhockey's R port of the skater RAPM: https://fastRhockey.sportsdataverse.org

    Example:
        Quick start::

            import numpy as np
            from sportsdataverse.nhl.nhl_player_impact_constants import weighted_ridge
            X = np.array([[1.0, 0.0], [0.0, 1.0], [1.0, 1.0]])
            y = np.array([2.0, -1.0, 1.0])
            beta = weighted_ridge(X, y, np.ones(3), lam=1e-6)
    """
    y = np.asarray(y, float)
    w = np.asarray(w, float)
    if sp.issparse(X):
        W = sp.diags(w)
        A = (X.T @ W @ X).tocsc()
        A = A + lam * sp.identity(A.shape[0], format="csc")
        b = X.T @ (w * y)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", MatrixRankWarning)
            beta = np.asarray(spsolve(A, b), dtype=float)
        if not np.isfinite(beta).all():
            raise np.linalg.LinAlgError("weighted_ridge: non-finite solution (singular system, or non-finite y or w)")
        return beta
    X = np.asarray(X, float)
    A = X.T @ (w[:, None] * X) + lam * np.eye(X.shape[1])
    b = X.T @ (w * y)
    return np.linalg.solve(A, b)
