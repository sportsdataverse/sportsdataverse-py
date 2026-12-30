"""Shared harness for the NBA/WNBA/G-League draft-and-projection spine (T3.4).

One home for every algorithm shared across the four draft/projection models
(``nba_draft_model``, ``nba_aging_curve``, ``nba_availability``,
``nba_rookie_projection``) and their WNBA by-reference shims:

- League-agnostic numpy fitters (``ridge_fit``, ``logistic_fit_irls``).
- Validation metrics (``spearman_corr``, ``auc``, ``mae``, ``calibration_table``).
- The as-of-class leakage boundary (``as_of_class_split``).
- The all-era, box-score-derived **career-value** common currency
  (``box_value_per100`` / ``career_value_from_seasons``), scale-anchored to the
  shipped ``nba_bpm`` on the 2016+ overlap era (see ``tools/models/nba_draft/fit_box_value.py``).
- The combine-feature builder (``build_combine_features``).
- Per-league fitted constants (``LEAGUE_CONSTANTS`` / ``get_constants``).

Design: the **math** here is league-agnostic; the **fitted numbers** (box-value
coefficients, replacement level) live in ``LEAGUE_CONSTANTS`` per league and are
never hard-coded inside an algorithm function.
"""

from __future__ import annotations

from dataclasses import dataclass, field

import numpy as np
import polars as pl
from scipy.special import expit
from scipy.stats import rankdata
from sportsdataverse._common.metrics import (
    calibration_table as calibration_table,
    mae as mae,
    spearman_corr as spearman_corr,
)

# ---------------------------------------------------------------------------
# Metrics
# ---------------------------------------------------------------------------


def auc(y_true: np.ndarray, p_pred: np.ndarray) -> float:
    """Area under the ROC curve via the Mann-Whitney U statistic.

    Args:
        y_true: Binary ground-truth labels (0/1).
        p_pred: Predicted probabilities, same length as ``y_true``.

    Returns:
        AUC as a plain ``float``; ``0.5`` (no discrimination) when one class
        is absent so callers never divide by zero.

    Example:
        Quick start::

            import numpy as np
            from sportsdataverse.nba.nba_draft_constants import auc
            auc(np.array([0, 0, 1, 1]), np.array([0.1, 0.2, 0.8, 0.9]))
    """
    y = np.asarray(y_true)
    p = np.asarray(p_pred, dtype=float)
    pos, neg = p[y == 1], p[y == 0]
    if pos.size == 0 or neg.size == 0:
        return 0.5
    r = rankdata(p)
    return float((r[y == 1].sum() - pos.size * (pos.size + 1) / 2) / (pos.size * neg.size))


# ---------------------------------------------------------------------------
# Fitters
# ---------------------------------------------------------------------------


def _add_intercept(X: np.ndarray) -> np.ndarray[tuple[int, int], np.dtype[np.float64]]:
    features = np.asarray(X, dtype=np.float64)
    design: np.ndarray[tuple[int, int], np.dtype[np.float64]] = np.column_stack([np.ones(features.shape[0]), features])
    return design


def _draft_targets(y: np.ndarray, rows: int) -> np.ndarray[tuple[int], np.dtype[np.float64]]:
    """Keep a column target from broadcasting across all rows in IRLS."""
    targets: np.ndarray[tuple[int], np.dtype[np.float64]] = np.asarray(y, dtype=np.float64)
    if targets.shape != (rows,):
        raise ValueError(f"Expected y with shape ({rows},), got {targets.shape}")
    return targets


def ridge_fit(X: np.ndarray, y: np.ndarray, lam: float) -> np.ndarray:
    """Closed-form ridge regression (normal equations), intercept unpenalized.

    Args:
        X: Feature matrix, shape ``(n_samples, n_features)``.
        y: Target vector, shape ``(n_samples,)``.
        lam: Ridge penalty strength (``0.0`` = ordinary least squares).

    Returns:
        Coefficient vector of length ``n_features + 1``: ``beta[0]`` is the
        intercept, ``beta[1:]`` are the feature slopes.

    Example:
        Quick start::

            import numpy as np
            from sportsdataverse.nba.nba_draft_constants import ridge_fit
            X = np.random.default_rng(0).normal(size=(50, 2))
            y = X @ np.array([1.0, -2.0]) + 3.0
            beta = ridge_fit(X, y, lam=1e-3)
    """
    Xi = _add_intercept(X)
    yv = _draft_targets(y, Xi.shape[0])
    p = Xi.shape[1]
    reg = lam * np.eye(p)
    reg[0, 0] = 0.0
    beta: np.ndarray[tuple[int], np.dtype[np.float64]] = np.linalg.solve(Xi.T @ Xi + reg, Xi.T @ yv)
    return beta


def logistic_fit_irls(X: np.ndarray, y: np.ndarray, *, max_iter: int = 50, tol: float = 1e-8) -> np.ndarray:
    """Logistic regression via iteratively reweighted least squares (IRLS).

    Args:
        X: Feature matrix, shape ``(n_samples, n_features)``.
        y: Binary target vector, shape ``(n_samples,)``.
        max_iter: Maximum IRLS iterations.
        tol: Convergence tolerance on the max coefficient change.

    Returns:
        Coefficient vector of length ``n_features + 1`` (intercept first).

    Example:
        Quick start::

            import numpy as np
            from sportsdataverse.nba.nba_draft_constants import logistic_fit_irls
            X = np.random.default_rng(1).normal(size=(100, 2))
            y = (X[:, 0] > 0).astype(int)
            beta = logistic_fit_irls(X, y)
    """
    Xi = _add_intercept(X)
    yv = _draft_targets(y, Xi.shape[0])
    beta: np.ndarray[tuple[int], np.dtype[np.float64]] = np.zeros(Xi.shape[1], dtype=np.float64)
    for _ in range(max_iter):
        eta = Xi @ beta
        mu = expit(eta)  # 1 / (1 + exp(-eta)) without overflowing once separable data drives |eta| up
        w = np.clip(mu * (1 - mu), 1e-9, None)
        z = eta + (yv - mu) / w
        beta_new = np.linalg.solve((Xi * w[:, None]).T @ Xi + 1e-6 * np.eye(Xi.shape[1]), (Xi * w[:, None]).T @ z)
        if np.max(np.abs(beta_new - beta)) < tol:
            beta = beta_new
            break
        beta = beta_new
    return beta


# ---------------------------------------------------------------------------
# Leakage boundary
# ---------------------------------------------------------------------------


def as_of_class_split(
    df: pl.DataFrame, cutoff_year: int, *, year_col: str = "draft_year"
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Split a frame into a training window and a strictly-future holdout.

    This is the as-of-class leakage boundary used by every predictive model
    in the spine: training uses classes/seasons at or before ``cutoff_year``,
    holdout is strictly after it.

    Args:
        df: Frame carrying ``year_col``.
        cutoff_year: Last year included in the training split.
        year_col: Column name to split on (``"draft_year"`` or ``"season"``).

    Returns:
        ``(train, holdout)`` tuple: ``train`` has ``year_col <= cutoff_year``,
        ``holdout`` has ``year_col > cutoff_year``.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nba.nba_draft_constants import as_of_class_split
            df = pl.DataFrame({"draft_year": [2015, 2016, 2017], "v": [1, 2, 3]})
            train, holdout = as_of_class_split(df, cutoff_year=2016)
    """
    return df.filter(pl.col(year_col) <= cutoff_year), df.filter(pl.col(year_col) > cutoff_year)


# ---------------------------------------------------------------------------
# League constants
# ---------------------------------------------------------------------------

BOX_VALUE_FEATURES: list[str] = ["pts100", "reb100", "ast100", "stl100", "blk100", "tov100", "ts_pct", "usg"]


@dataclass(frozen=True)
class LeagueConstants:
    """Per-league fitted constants for the draft/projection spine.

    Attributes:
        replacement: Replacement-level ``box_value_per100`` (VORP convention).
        box_value_coef: ``[intercept, *BOX_VALUE_FEATURES coefficients]`` (9 floats),
            fit vs the shipped ``nba_bpm`` (see ``tools/models/nba_draft/fit_box_value.py``).
        peak_age: Aging-curve peak age for this league. Mirrors the fitted
            ``{prefix}_aging_curve.json`` artifact's ``peak_age`` (nba/wnba
            = 29, from ``tools/models/nba_draft/fit_aging_curve.py``); gleague has no
            fitted curve yet so its value is a seeded placeholder. Informational
            only -- the runtime reads ``peak_age`` from the loaded artifact,
            not this field.
        games_full_season: Games in a full regular season (82 NBA/WNBA-scaled
            below; WNBA plays a shorter season).
        artifact_prefix: Bundled-artifact filename prefix under
            ``sportsdataverse/nba/models/`` (``"nba"``/``"wnba"``/``"gleague"``).
    """

    replacement: float
    box_value_coef: list[float] = field(default_factory=list)
    peak_age: float = 27.0
    games_full_season: int = 82
    artifact_prefix: str = "nba"


# NBA box_value_coef/replacement are fit in tools/models/nba_draft/fit_box_value.py
# against the shipped nba_bpm (2016-17..2019-20 overlap, combine-class
# players) -- see that script's printed diagnostics for provenance.
#
# WNBA: as of the Phase 5 re-fit (tools/models/wnba_draft/), the four bundled JSON
# artifacts (wnba_draft_value / wnba_aging_curve / wnba_availability /
# wnba_rookie_projection.json) are genuinely fit on real WNBA data captured
# from stats.wnba.com. box_value_coef/replacement themselves remain the
# NBA-fit values by deliberate, documented choice -- there is no wnba_bpm (or
# any other independent advanced-metric anchor) to ridge-regress WNBA box
# rates against, so re-fitting those two numbers specifically is not
# achievable with data available today (see tools/models/wnba_draft/fit_box_value.py's
# module docstring). This is a permanent caveat, not a "pending" TODO.
#
# G-League still seeds from the NBA fit outright (no re-fit attempted yet)
# pending its own anchor.
LEAGUE_CONSTANTS: dict[str, LeagueConstants] = {
    "nba": LeagueConstants(
        replacement=-22.6616,
        box_value_coef=[
            -134.4456,
            0.8133,
            0.1469,
            0.7374,
            0.6847,
            0.4375,
            -0.3049,
            -1.9082,
            0.5861,
        ],
        peak_age=29.0,
        games_full_season=82,
        artifact_prefix="nba",
    ),
    "wnba": LeagueConstants(
        replacement=-22.6616,
        box_value_coef=[
            -134.4456,
            0.8133,
            0.1469,
            0.7374,
            0.6847,
            0.4375,
            -0.3049,
            -1.9082,
            0.5861,
        ],
        peak_age=29.0,
        games_full_season=40,
        artifact_prefix="wnba",
    ),
    "gleague": LeagueConstants(
        replacement=-22.6616,
        box_value_coef=[
            -134.4456,
            0.8133,
            0.1469,
            0.7374,
            0.6847,
            0.4375,
            -0.3049,
            -1.9082,
            0.5861,
        ],
        peak_age=25.0,
        games_full_season=50,
        artifact_prefix="gleague",
    ),
}


def get_constants(league: str) -> LeagueConstants:
    """Look up the fitted constants table for a league.

    Args:
        league: One of ``"nba"``, ``"wnba"``, ``"gleague"``.

    Returns:
        The league's :class:`LeagueConstants`.

    Raises:
        ValueError: If ``league`` is not a known key.

    Example:
        Quick start::

            from sportsdataverse.nba.nba_draft_constants import get_constants
            get_constants("nba").peak_age
    """
    try:
        return LEAGUE_CONSTANTS[league]
    except KeyError as exc:
        raise ValueError(f"Unknown league {league!r}; expected one of {sorted(LEAGUE_CONSTANTS)}") from exc


# ---------------------------------------------------------------------------
# Career-value box formula
# ---------------------------------------------------------------------------


def box_value_per100(feats: pl.DataFrame, *, league: str = "nba") -> pl.Series:
    """Linear box-score value score per 100 possessions.

    Args:
        feats: Frame carrying all of :data:`BOX_VALUE_FEATURES`.
        league: League key for :func:`get_constants`.

    Returns:
        ``Float64`` series, the dot product of ``[1, *BOX_VALUE_FEATURES]``
        with the league's fitted ``box_value_coef``.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nba.nba_draft_constants import box_value_per100
            feats = pl.DataFrame({
                "pts100": [25.0], "reb100": [7.0], "ast100": [5.0], "stl100": [1.2],
                "blk100": [0.8], "tov100": [2.5], "ts_pct": [0.58], "usg": [26.0],
            })
            box_value_per100(feats)
    """
    coef = get_constants(league).box_value_coef
    intercept, slopes = coef[0], coef[1:]
    expr = pl.lit(intercept)
    for name, c in zip(BOX_VALUE_FEATURES, slopes, strict=True):
        expr = expr + pl.col(name).fill_null(0.0) * c
    return feats.select(expr.alias("box_value_per100"))["box_value_per100"]


def career_value_from_seasons(season_stats: pl.DataFrame, *, league: str = "nba") -> pl.DataFrame:
    """Aggregate per-season box rates into an all-era career-value label.

    ``season_vorp = (box_value_per100 - replacement) * minutes / 1000``;
    ``career_value = sum(season_vorp)`` over all rows for a player. This is
    the common-currency label consumed by the draft (①) and rookie/soph (④)
    models, fit and cited in ``tools/models/nba_draft/fit_box_value.py``.

    Args:
        season_stats: Per-``(player_id, season)`` rows carrying
            :data:`BOX_VALUE_FEATURES` + ``minutes``.
        league: League key for :func:`get_constants`.

    Returns:
        Frame ``player_id, career_value:Float64, seasons_played:Int64,
        total_minutes:Float64`` — one row per distinct ``player_id``.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nba.nba_draft_constants import career_value_from_seasons
            season_stats = pl.DataFrame({
                "player_id": ["1"], "pts100": [25.0], "reb100": [7.0], "ast100": [5.0],
                "stl100": [1.2], "blk100": [0.8], "tov100": [2.5], "ts_pct": [0.58],
                "usg": [26.0], "minutes": [2000.0],
            })
            career_value_from_seasons(season_stats)
    """
    replacement = get_constants(league).replacement
    scored = season_stats.with_columns(box_value_per100(season_stats, league=league).alias("_box_value"))
    scored = scored.with_columns(
        ((pl.col("_box_value") - replacement) * pl.col("minutes") / 1000.0).alias("_season_vorp")
    )
    return (
        scored.group_by("player_id")
        .agg(
            pl.col("_season_vorp").sum().alias("career_value"),
            pl.len().alias("seasons_played"),
            pl.col("minutes").sum().alias("total_minutes"),
        )
        .with_columns(pl.col("seasons_played").cast(pl.Int64))
        .select("player_id", "career_value", "seasons_played", "total_minutes")
    )


# ---------------------------------------------------------------------------
# Combine-feature builder
# ---------------------------------------------------------------------------

COMBINE_FEATURES: list[str] = [
    "height_wo_shoes",
    "weight",
    "wingspan",
    "standing_reach",
    "body_fat_pct",
    "hand_length",
    "hand_width",
    "lane_agility",
    "three_quarter_sprint",
    "standing_vertical",
    "max_vertical",
    "spot_fifteen_corner_left_pct",
    "offdrib_fifteen_top_pct",
    "bmi",
    "wingspan_diff",
]


# The combine wrappers' names for the measurements ``COMBINE_FEATURES`` calls otherwise.
_WRAPPER_RENAMES: dict[str, str] = {
    "lane_agility_time": "lane_agility",
    "standing_vertical_leap": "standing_vertical",
    "max_vertical_leap": "max_vertical",
    "fifteen_corner_left_pct": "spot_fifteen_corner_left_pct",
    "off_drib_fifteen_top_key_pct": "offdrib_fifteen_top_pct",
}


def _assert_utf8_player_id(df: pl.DataFrame, name: str) -> None:
    if "player_id" in df.columns and df.schema["player_id"] != pl.Utf8:
        raise ValueError(f"{name}.player_id must be Utf8, got {df.schema['player_id']}")


def build_combine_features(
    anthro: pl.DataFrame,
    drills: pl.DataFrame,
    spot: pl.DataFrame,
    nonstat: pl.DataFrame,
    *,
    league: str = "nba",
) -> pl.DataFrame:
    """Join the four combine frames into one per-prospect feature vector.

    Renames the wrappers' measurement columns to :data:`COMBINE_FEATURES` names
    (``lane_agility_time`` -> ``lane_agility``, ...), keeps only those and the keys,
    left-joins ``drills``/``spot``/``nonstat`` onto ``anthro`` on ``player_id`` (+
    ``draft_year`` when present), asserts ``player_id`` is ``Utf8`` on every
    input, casts every measurement to ``Float64`` (some seasons send numbers as
    text) and derives ``bmi`` and ``wingspan_diff``. A missing measurement stays
    null. Retained for the WNBA shims and research; ``nba_draft_model`` no
    longer reads combine data (it scores pick curves).

    Args:
        anthro: ``nba_stats_draftcombineplayeranthro``-shaped frame.
        drills: ``nba_stats_draftcombinedrillresults``-shaped frame.
        spot: ``nba_stats_draftcombinespotshooting``-shaped frame.
        nonstat: ``nba_stats_draftcombinenonstationaryshooting``-shaped frame.
        league: League key (unused today, reserved for league-specific
            imputation constants).

    Returns:
        Frame ``player_id, draft_year`` (when present in ``anthro``) plus
        :data:`COMBINE_FEATURES`. Empty ``anthro`` -> zero-row frame with the
        full schema.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nba.nba_draft_constants import build_combine_features
            anthro = pl.DataFrame({
                "player_id": ["1"], "draft_year": [2019], "height_wo_shoes": [78.0],
                "weight": [210.0], "wingspan": [82.0], "standing_reach": [102.0],
                "body_fat_pct": [7.0], "hand_length": [9.0], "hand_width": [10.0],
            })
            empty = pl.DataFrame({"player_id": []}, schema={"player_id": pl.Utf8})
            build_combine_features(anthro, empty, empty, empty)
    """
    del league  # reserved for future league-specific imputation
    for frame, name in ((anthro, "anthro"), (drills, "drills"), (spot, "spot"), (nonstat, "nonstat")):
        _assert_utf8_player_id(frame, name)

    if anthro.is_empty():
        schema = {"player_id": pl.Utf8, "draft_year": pl.Int64, **dict.fromkeys(COMBINE_FEATURES, pl.Float64)}
        return pl.DataFrame(schema=schema)

    join_keys = ["player_id"] + (["draft_year"] if "draft_year" in anthro.columns else [])

    def measurements(frame: pl.DataFrame) -> pl.DataFrame:
        # Every wrapper also carries first_name/last_name/position...; keep only keys and features.
        frame = frame.rename(
            {k: v for k, v in _WRAPPER_RENAMES.items() if k in frame.columns and v not in frame.columns}
        )
        return frame.select([c for c in join_keys + COMBINE_FEATURES if c in frame.columns])

    joined = measurements(anthro)
    for other in (drills, spot, nonstat):
        if other.is_empty():
            continue
        other = measurements(other)
        other_keys = [k for k in join_keys if k in other.columns]
        # A repeated side-table key would multiply a prospect's training weight.
        joined = joined.join(other, on=other_keys, how="left", validate="m:1")

    for col in COMBINE_FEATURES:
        if col not in joined.columns:
            joined = joined.with_columns(pl.lit(None).cast(pl.Float64).alias(col))

    joined = joined.with_columns([pl.col(c).cast(pl.Float64, strict=False) for c in COMBINE_FEATURES])
    joined = joined.with_columns(
        (pl.col("weight") / (pl.col("height_wo_shoes") ** 2) * 703.0).alias("bmi"),
        (pl.col("wingspan") - pl.col("height_wo_shoes")).alias("wingspan_diff"),
    )

    keep = ["player_id"] + (["draft_year"] if "draft_year" in joined.columns else []) + COMBINE_FEATURES
    return joined.select(keep)
