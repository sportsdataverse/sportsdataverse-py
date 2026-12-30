"""Out-of-sample validation harness for the NBA model zoo.

A model is a design-matrix estimator (``fit(X, y) -> FitResult``); the harness
owns the player-id column map (from ``build_rapm_design``) and scores fitted
coefficients against held-out games. See the spec for the four oracles and the
synthetic meta-oracle that proves the harness itself correct.
"""

from __future__ import annotations

import copy
import datetime
from collections.abc import Callable
from collections.abc import Iterator as _Iterator
from dataclasses import dataclass
from itertools import pairwise as _pairwise
from typing import Protocol, TypeAlias
from typing import cast as _cast

import numpy as np
import polars as pl
from scipy.sparse import csr_matrix
from sklearn.linear_model import RidgeCV

from .nba_oracle_data import normalize_player_name
from .nba_rapm import DEFAULT_RAPM_ALPHAS, build_rapm_design

_OFF: list[str] = [f"off_player_{i}" for i in range(1, 6)]
_DEF: list[str] = [f"def_player_{i}" for i in range(1, 6)]


@dataclass(frozen=True)
class FitResult:
    """A fitted RAPM-family model's coefficients on the raw per-possession scale.

    Attributes:
        coef: Shape ``(2P,)``; offense columns ``0..P-1`` then defense ``P..2P-1``,
            index-aligned to the ``player_ids`` the harness built the design with.
        intercept: Scalar regression intercept.
        posterior: Optional ``(S, 2P)`` posterior samples; only models that emit
            uncertainty set it (enables interval calibration). ``None`` for point models.
    """

    coef: np.ndarray
    intercept: float
    posterior: np.ndarray | None = None


class RapmModel(Protocol):
    """Design-matrix estimator: fit a sparse design ``X`` against targets ``y``."""

    def fit(self, X: csr_matrix, y: np.ndarray) -> FitResult: ...


@dataclass
class RatingsFit:
    """A ratings model's per-player per-100 offense/defense ratings.

    Attributes:
        o_ratings: player_id -> offensive rating (points per 100 possessions).
        d_ratings: player_id -> defensive rating (per-100; positive = good defense,
            i.e. lowers opponent points — the ``nba_rapm`` d_rapm convention).
        posterior: Optional posterior samples; only models emitting one populate it.
    """

    o_ratings: dict[int, float]
    d_ratings: dict[int, float]
    posterior: np.ndarray | None = None


class RatingsModel(Protocol):
    """A box/ratings model: emits per-player OBPM/DBPM from a fold's possessions.

    ``fit_ratings`` receives the fold's possession frame and must restrict any box
    aggregation to ``possessions["game_id"]`` (the leakage guard).
    """

    def fit_ratings(self, possessions: pl.DataFrame) -> RatingsFit: ...


class PriorModel(Protocol):
    """A design-matrix model that shrinks toward a per-player prior mean.

    ``prior`` maps player_id -> (o_prior, d_prior) in per-100 units; the harness aligns it
    onto the 2P design columns and passes ``prior_mean`` (per-possession) to ``fit_with_prior``.
    """

    prior: dict[int, tuple[float, float]]

    def fit_with_prior(self, X: csr_matrix, y: np.ndarray, prior_mean: np.ndarray) -> FitResult: ...


# a harness model is a design-matrix RapmModel, a box/ratings RatingsModel, or a prior-informed PriorModel
AnyModel: TypeAlias = RapmModel | RatingsModel | PriorModel

# builds a prior, {player_id: (o_prior, d_prior)} per 100 possessions, from the possessions it is given
PriorBuilder: TypeAlias = Callable[[pl.DataFrame], dict[int, tuple[float, float]]]


def _fit_on(model: object, possessions: pl.DataFrame) -> tuple[FitResult, list[int]]:
    """Fit any harness model on ``possessions`` and return ``(FitResult, player_ids)``.

    Routes by model kind: a ``PriorModel`` (has ``fit_with_prior``) has its
    per-player prior aligned to the design columns and fit via ``fit_with_prior``;
    a ``RatingsModel`` (has ``fit_ratings``) has its per-100 ratings mapped onto
    the design's per-possession coef vector
    (``coef[i]=o/100``, ``coef[P+i]=-d/100``, ``intercept=mean(y - X @ coef)``);
    otherwise the model's ``fit(X, y)`` is used unchanged (byte-identical RAPM path).

    Args:
        model: A ``RapmModel`` (``fit``), a ``RatingsModel`` (``fit_ratings``),
            or a ``PriorModel`` (``fit_with_prior``).
        possessions: The (train) possession+lineup frame.

    Returns:
        ``(FitResult, pids)`` where ``pids`` is ``build_rapm_design``'s ordered player-id
        list. Returns ``(FitResult(np.zeros(0), 0.0), [])`` when there are no players.
    """
    X, y, pids = build_rapm_design(possessions)
    if not pids:
        return FitResult(coef=np.zeros(0, dtype=np.float64), intercept=0.0), pids
    if hasattr(model, "fit_with_prior"):
        P = len(pids)
        prior_mean: np.ndarray = np.zeros(2 * P, dtype=np.float64)
        prior = getattr(model, "prior", {})
        for k, pid in enumerate(pids):
            o, d = prior.get(int(pid), (0.0, 0.0))
            prior_mean[k] = o / 100.0
            prior_mean[P + k] = -d / 100.0
        return model.fit_with_prior(X, y, prior_mean), pids
    if hasattr(model, "fit_ratings"):
        rf = model.fit_ratings(possessions)
        P = len(pids)
        coef: np.ndarray = np.zeros(2 * P, dtype=np.float64)
        for k, pid in enumerate(pids):
            coef[k] = rf.o_ratings.get(int(pid), 0.0) / 100.0
            coef[P + k] = -rf.d_ratings.get(int(pid), 0.0) / 100.0
        intercept = float(np.mean(y - (X @ coef)))  # after the loop: coef fully built, one matmul
        return FitResult(coef=coef, intercept=intercept, posterior=rf.posterior), pids
    return model.fit(X, y), pids  # type: ignore[attr-defined]


class RidgeRapmModel:
    """Reference model: the merged plain-RAPM RidgeCV fit, adapted to ``RapmModel``.

    Args:
        alphas: Ridge penalty grid for cross-validation. Defaults to the merged
            ``DEFAULT_RAPM_ALPHAS``.

    Example:
        Build a design from possession stints and fit the reference model::

            import polars as pl
            from sportsdataverse.nba.nba_rapm import build_rapm_design
            from sportsdataverse.nba.nba_model_validation import RidgeRapmModel

            rows = {
                "off_player_1": [1, 6], "off_player_2": [2, 7],
                "off_player_3": [3, 8], "off_player_4": [4, 9],
                "off_player_5": [5, 10],
                "def_player_1": [6, 1], "def_player_2": [7, 2],
                "def_player_3": [8, 3], "def_player_4": [9, 4],
                "def_player_5": [10, 5],
                "points": [2, 0],
            }
            poss = pl.DataFrame(rows)
            X, y, pids = build_rapm_design(poss)
            fit = RidgeRapmModel().fit(X, y)
            print(fit.coef.shape)    # (20,) — 10 players × 2 sides
            print(fit.posterior)     # None — point estimator
    """

    def __init__(self, alphas: np.ndarray = DEFAULT_RAPM_ALPHAS) -> None:
        self._alphas = alphas

    def fit(self, X: csr_matrix, y: np.ndarray) -> FitResult:
        """Fit RidgeCV and return coefficients + intercept (no posterior).

        Args:
            X: Sparse design matrix of shape ``(n_possessions, 2P)``.
            y: Target points per possession, shape ``(n_possessions,)``.

        Returns:
            FitResult with ``coef`` shape ``(2P,)``, scalar ``intercept``,
            and ``posterior=None``.
        """
        model = RidgeCV(alphas=self._alphas, fit_intercept=True)
        model.fit(X, y)
        return FitResult(
            coef=np.asarray(model.coef_, dtype=np.float64),
            intercept=float(model.intercept_),
            posterior=None,
        )


def _design_with_ids(
    possessions: pl.DataFrame,
    player_ids: list[int],
    *,
    unknown_player_rating: float = 0.0,  # v1: unknown players contribute 0 (league-average); reserved for a future non-zero prior
) -> tuple[csr_matrix, np.ndarray]:
    """Build a design matrix against a FIXED ``player_ids`` column map.

    Used to score a held-out split with the training fit: a player absent from
    ``player_ids`` (unseen in training) has no column and contributes nothing to
    the prediction (the ``unknown_player_rating=0.0`` neutral prior). Rows with a
    null lineup cell are dropped (mirrors ``build_rapm_design``).

    Args:
        possessions: Held-out possession frame (same lineup + ``points`` columns).
        player_ids: The training design's sorted player ids (defines the columns).
        unknown_player_rating: Reserved; only ``0.0`` (skip unknown players) is
            implemented in v1.

    Returns:
        ``(X, y)`` with ``X`` shape ``(n_rows, 2 * len(player_ids))`` float64 and
        ``y`` the possession points. Empty input → ``(csr_matrix((0, 2P)), empty)``.
    """
    P = len(player_ids)
    if possessions.is_empty() or P == 0:
        return csr_matrix((0, 2 * P)), np.empty(0, dtype=np.float64)
    possessions = possessions.drop_nulls(subset=_OFF + _DEF)
    if possessions.is_empty():
        return csr_matrix((0, 2 * P)), np.empty(0, dtype=np.float64)

    idx = {p: k for k, p in enumerate(player_ids)}
    off = possessions.select(_OFF).to_numpy().astype(np.int64)
    deff = possessions.select(_DEF).to_numpy().astype(np.int64)
    n = possessions.height
    rows: list[int] = []
    cols: list[int] = []
    for r in range(n):
        for p in off[r]:
            c = idx.get(int(p))
            if c is not None:
                rows.append(r)
                cols.append(c)
        for p in deff[r]:
            c = idx.get(int(p))
            if c is not None:
                rows.append(r)
                cols.append(P + c)
    data: np.ndarray = np.ones(len(rows), dtype=np.float64)
    X = csr_matrix((data, (rows, cols)), shape=(n, 2 * P))
    y = possessions["points"].to_numpy().astype(np.float64)
    return X, y


def predict_points(X: csr_matrix, fit: FitResult) -> np.ndarray:
    """Predicted offense points per possession: ``X @ coef + intercept``.

    Args:
        X: Sparse design matrix of shape ``(n_possessions, 2P)``.
        fit: Fitted model result from ``RapmModel.fit``.

    Returns:
        Float64 array of shape ``(n_possessions,)`` with predicted points.
    """
    # A column vector also multiplies successfully but broadcasts against
    # the observed 1-D points into an n-by-n residual matrix.
    if fit.coef.shape != (X.shape[1],):
        raise ValueError(f"Expected one coefficient per design column ({X.shape[1]},), got {fit.coef.shape}")
    predictions: np.ndarray = np.asarray(X @ fit.coef, dtype=np.float64) + fit.intercept
    return predictions


@dataclass(frozen=True)
class RetrodictionResult:
    """Out-of-sample retrodiction metrics from k-fold-over-games cross-validation.

    Attributes:
        game_margin_rmse: RMSE of predicted vs actual per-(game, team) margins on
            held-out games, pooled across all folds.
        game_margin_corr: Pearson correlation of predicted vs actual margins,
            pooled across all folds. ``nan`` / 0 when fewer than 2 test margins.
        baseline_rmse: RMSE of a zero-margin (tossup) baseline on the same held-out
            margins — predicts 0 margin for every game; the floor any model must beat.
        poss_rmse: RMSE of per-possession predicted vs actual points, pooled across
            all folds (granular sanity check).
        n_test_games: Total number of distinct game_ids actually evaluated across all
            non-degenerate folds (folds skipped for empty train/test or no players
            are excluded).
    """

    game_margin_rmse: float
    game_margin_corr: float
    baseline_rmse: float
    poss_rmse: float
    n_test_games: int


def _team_game_margins(
    possessions: pl.DataFrame,
    pred_points: np.ndarray,
) -> tuple[np.ndarray, np.ndarray]:
    """Aggregate per-possession predicted vs actual points to per-(game, team) margins.

    A team's margin = (points it scored on its offensive possessions) minus
    (points it allowed on its defensive possessions = the opponent's offensive
    possessions). Returned as aligned (predicted, actual) arrays over each
    (game_id, team) present.

    Args:
        possessions: Possession frame with ``game_id``, ``offense_team_id``, and
            ``points`` columns. Must not be empty.
        pred_points: Per-possession predicted points, shape ``(n_rows,)``, aligned
            row-for-row with ``possessions``.

    Returns:
        ``(predicted_margins, actual_margins)`` as float64 numpy arrays of equal
        length — one entry per (game_id, offense_team_id) pair.
    """
    df = possessions.select(["game_id", "offense_team_id", "points"]).with_columns(pl.Series("pred", pred_points))
    scored = df.group_by(["game_id", "offense_team_id"]).agg(
        pl.col("points").sum().alias("scored"),
        pl.col("pred").sum().alias("scored_pred"),
    )
    game_tot = df.group_by("game_id").agg(
        pl.col("points").sum().alias("g_pts"),
        pl.col("pred").sum().alias("g_pred"),
    )
    m = scored.join(game_tot, on="game_id", how="left")
    m = m.with_columns(
        (pl.col("scored") - (pl.col("g_pts") - pl.col("scored"))).alias("actual_margin"),
        (pl.col("scored_pred") - (pl.col("g_pred") - pl.col("scored_pred"))).alias("pred_margin"),
    )
    return (
        m["pred_margin"].to_numpy().astype(np.float64),
        m["actual_margin"].to_numpy().astype(np.float64),
    )


def _rmse(a: np.ndarray, b: np.ndarray) -> float:
    """Root mean squared error between arrays ``a`` and ``b``.

    Args:
        a: Predicted values.
        b: Actual values.

    Returns:
        ``float`` RMSE, or ``nan`` when the arrays are empty.
    """
    return float(np.sqrt(np.mean((a - b) ** 2))) if a.size else float("nan")


def retrodiction(
    model: AnyModel,
    possessions: pl.DataFrame,
    *,
    k_folds: int = 5,
    seed: int = 0,
) -> RetrodictionResult:
    """Oracle ①: k-fold-over-games out-of-sample game-margin RMSE + correlation.

    Games are partitioned into ``k_folds`` disjoint folds (never split a game
    across train/test). For each fold: fit on the other games, predict the held-out
    games' possessions, aggregate to per-(game, team) margins. Scores pool all
    held-out margins. Baseline = zero-margin (tossup) predictor: predicts 0 margin
    for every held-out game.

    Args:
        model: A ``RapmModel`` instance.
        possessions: A season (or multi-game) possession+lineup frame with
            ``game_id``, ``offense_team_id``, ``points``, and the ten lineup
            columns (``off_player_1..5``, ``def_player_1..5``).
        k_folds: Number of game folds (default 5).
        seed: RNG seed for the game shuffle (default 0 for determinism).

    Returns:
        ``RetrodictionResult``. All metrics are ``nan`` and ``n_test_games=0``
        on empty input or when every fold is degenerate (no train or test rows).
    """
    if possessions.is_empty():
        return RetrodictionResult(float("nan"), float("nan"), float("nan"), float("nan"), 0)

    games = sorted(
        possessions["game_id"].unique().to_list()
    )  # sort: polars unique() order isn't guaranteed stable across calls
    rng = np.random.default_rng(seed)
    rng.shuffle(games)
    folds = np.array_split(np.array(games, dtype=object), min(k_folds, len(games)))

    pred_m: list[np.ndarray] = []
    act_m: list[np.ndarray] = []
    base_m: list[np.ndarray] = []
    poss_pred: list[np.ndarray] = []
    poss_act: list[np.ndarray] = []
    evaluated_games: set = set()

    for fold in folds:
        test_ids = set(fold.tolist())
        train = possessions.filter(~pl.col("game_id").is_in(list(test_ids)))
        test = possessions.filter(pl.col("game_id").is_in(list(test_ids)))
        if train.is_empty() or test.is_empty():
            continue
        fit, pids = _fit_on(model, train)
        if not pids:
            continue
        X_te, y_te = _design_with_ids(test, pids)
        # rebuild aligned test frame (rows with null lineups are dropped by _design_with_ids)
        test_valid = test.drop_nulls(subset=_OFF + _DEF)
        pp = predict_points(X_te, fit)
        p_pred, p_act = _team_game_margins(test_valid, pp)
        pred_m.append(p_pred)
        act_m.append(p_act)
        base_m.append(np.zeros_like(p_act))  # zero-margin (tossup) baseline
        poss_pred.append(pp)
        poss_act.append(y_te)
        evaluated_games |= test_ids

    if not pred_m:
        return RetrodictionResult(float("nan"), float("nan"), float("nan"), float("nan"), 0)

    P = np.concatenate(pred_m)
    A = np.concatenate(act_m)
    B = np.concatenate(base_m)
    corr = float(np.corrcoef(P, A)[0, 1]) if P.size > 1 and np.std(P) > 0 else 0.0
    return RetrodictionResult(
        game_margin_rmse=_rmse(P, A),
        game_margin_corr=corr,
        baseline_rmse=_rmse(B, A),
        poss_rmse=_rmse(np.concatenate(poss_pred), np.concatenate(poss_act)),
        n_test_games=len(evaluated_games),
    )


@dataclass(frozen=True)
class ReliabilityResult:
    """Split-half reliability of per-player ratings with Spearman-Brown adjustment.

    Attributes:
        split_half_corr: Pearson correlation of per-player total ratings fitted on
            the two random game halves. ``nan`` when fewer than 3 shared players.
        spearman_brown: Spearman-Brown prophecy formula correction for the full-season
            test length: ``2r / (1 + r)``. ``nan`` when ``split_half_corr`` is ``nan``
            or exactly -1.
        n_shared_players: Number of players present in both halves (the basis for
            the correlation).
    """

    split_half_corr: float
    spearman_brown: float
    n_shared_players: int


def _fit_ratings(model: AnyModel, possessions: pl.DataFrame) -> dict[int, float]:
    """Fit the model on ``possessions`` and return player_id -> total rating (o - d_raw).

    Args:
        model: A ``RapmModel`` instance.
        possessions: A possession+lineup frame.

    Returns:
        Dict mapping player_id to total impact rating (offense coef minus defense coef).
        Empty dict when ``possessions`` has no players.
    """
    fit, pids = _fit_on(model, possessions)
    if not pids:
        return {}
    P = len(pids)
    total = fit.coef[:P] - fit.coef[P:]  # offense minus (raw) defense coef = total impact
    return {int(p): float(total[k]) for k, p in enumerate(pids)}


def _with_half_prior(model: AnyModel, half: pl.DataFrame, prior_for: PriorBuilder | None) -> AnyModel:
    """``model`` itself, or with ``prior_for`` a copy of it whose prior comes from ``half`` alone."""
    if prior_for is None:
        return model
    # reliability checks fit_with_prior before splitting the games.
    own = copy.copy(_cast(PriorModel, model))
    if own is model:
        raise ValueError("prior_for requires a model that can be copied independently")
    own.prior = dict(prior_for(half))
    return own


def reliability(
    model: AnyModel,
    possessions: pl.DataFrame,
    *,
    seed: int = 0,
    prior_for: PriorBuilder | None = None,
) -> ReliabilityResult:
    """Oracle ②: split-half reliability of the per-player rating across two game halves.

    Randomly halves the games, fits each half independently, and correlates the
    per-player total ratings over players present in both. Reports the raw split-
    half correlation and the Spearman-Brown-adjusted full-season reliability
    ``2r / (1 + r)``.

    A :class:`PriorModel` carries one prior, and by default both halves shrink toward it. When that prior was
    built from the season being split, each half has then seen the other's games, and the figure is too high: by
    0.07 to 0.10 for the NBA's box-prior rating and 0.08 to 0.19 for the WNBA's, on average over the test seasons.
    Pass ``prior_for`` to build a separate prior from each half's own games. A prior from earlier seasons only needs
    no ``prior_for``.

    Args:
        model: A ``RapmModel``, ``RatingsModel`` or ``PriorModel`` instance. It is never changed.
        possessions: A season (or multi-game) possession+lineup frame with
            ``game_id``, ``offense_team_id``, ``points``, and the ten lineup
            columns (``off_player_1..5``, ``def_player_1..5``).
        seed: RNG seed for the game shuffle (default 0 for determinism).
        prior_for: Called once per half with that half's possessions; returns the half's prior, ``{player_id:
            (o_prior, d_prior)}`` per 100 possessions. Limit any box score it reads to the ``game_id``s it is
            given. ``None`` (the default) fits both halves with ``model.prior``.

    Returns:
        ``ReliabilityResult``. ``split_half_corr`` and ``spearman_brown`` are ``nan``
        and ``n_shared_players=0`` on empty input or when fewer than 3 players are
        shared between the two halves.

    Raises:
        ValueError: If ``prior_for`` is given for a model with no ``fit_with_prior`` or whose copy is itself.

    Example:
        Quick start::

            from sportsdataverse.nba.nba_model_validation import RidgeRapmModel, reliability
            reliability(RidgeRapmModel(), possessions).spearman_brown

        A separate box prior for each half::

            def half_prior(half):
                box = logs.join(half.select("game_id").unique(), on="game_id", how="semi")
                return AdjRapmModel.from_spm(nba_spm(features(box), coef)).prior

            reliability(AdjRapmModel({}), possessions, prior_for=half_prior)
    """
    if prior_for is not None and not hasattr(model, "fit_with_prior"):
        raise ValueError(f"prior_for needs a model with fit_with_prior; {type(model).__name__} has none")
    if possessions.is_empty():
        return ReliabilityResult(float("nan"), float("nan"), 0)
    games = sorted(
        possessions["game_id"].unique().to_list()
    )  # sort: polars unique() order isn't guaranteed stable across calls
    rng = np.random.default_rng(seed)
    rng.shuffle(games)
    mid = len(games) // 2
    a = possessions.filter(pl.col("game_id").is_in(games[:mid]))
    b = possessions.filter(pl.col("game_id").is_in(games[mid:]))
    ra, rb = (_fit_ratings(_with_half_prior(model, half, prior_for), half) for half in (a, b))
    shared = sorted(set(ra) & set(rb))
    if len(shared) < 3:
        return ReliabilityResult(float("nan"), float("nan"), len(shared))
    va = np.array([ra[p] for p in shared])
    vb = np.array([rb[p] for p in shared])
    r = float(np.corrcoef(va, vb)[0, 1]) if np.std(va) > 0 and np.std(vb) > 0 else 0.0
    sb = (2 * r / (1 + r)) if r > -1 else float("nan")
    return ReliabilityResult(split_half_corr=r, spearman_brown=sb, n_shared_players=len(shared))


@dataclass(frozen=True)
class CrossSeasonResult:
    """Cross-season predictivity metrics from season-N ratings applied to season N+1.

    Attributes:
        outcome_corr: Pearson correlation of predicted vs actual per-(game, team)
            margins in season N+1 when predicted with season-N coefficients.
            ``nan`` when fewer than 2 adjacent season pairs are available.
        outcome_rmse: RMSE of the same margin predictions. ``nan`` on insufficient data.
        rating_corr: Pearson correlation of season-N per-player ratings with
            season N+1 ratings over players shared across both seasons. Tests
            whether skill persists year-to-year. ``nan`` when fewer than 3 shared
            players exist.
        coverage_pct: Percentage of season N+1 lineup slots (across all valid
            possessions) whose player was seen in season N. Measures how much of
            the N+1 population is covered by the N model.
        n_shared_players: Total shared-player count summed across all adjacent pairs.
    """

    outcome_corr: float
    outcome_rmse: float
    rating_corr: float
    coverage_pct: float
    n_shared_players: int


def cross_season(
    model: AnyModel,
    season_frames: list[pl.DataFrame],
    *,
    unknown_player_rating: float = 0.0,
) -> CrossSeasonResult:
    """Oracle ③: do season-N ratings predict season N+1 outcomes and ratings?

    For each adjacent (N, N+1) pair: fit N -> coef_N; predict N+1's possessions
    with coef_N (players unseen in N contribute ``unknown_player_rating``, v1=0);
    aggregate to N+1 game margins for the outcome scores. Also correlate the N
    ratings with the N+1 ratings over shared players. Multiple pairs are averaged.
    ``coverage_pct`` = share of N+1 lineup slots whose player was seen in N.

    Args:
        model: A ``RapmModel`` instance.
        season_frames: Ordered list of per-season possession frames (season N,
            season N+1, ...). Must contain at least 2 frames to produce non-nan
            results.
        unknown_player_rating: Reserved; only ``0.0`` (skip unknown players) is
            implemented in v1.

    Returns:
        ``CrossSeasonResult``. All metrics are ``nan`` and ``n_shared_players=0``
        when fewer than 2 season frames are provided.
    """
    if len(season_frames) < 2:
        return CrossSeasonResult(float("nan"), float("nan"), float("nan"), float("nan"), 0)
    out_corrs: list[float] = []
    out_rmses: list[float] = []
    rate_corrs: list[float] = []
    covs: list[float] = []
    shared_counts: list[int] = []
    for n, np1 in _pairwise(season_frames):
        fit_n, pids_n = _fit_on(model, n)
        if not pids_n:
            continue
        # outcome: predict N+1 with coef_N
        X_np1, _ = _design_with_ids(np1, pids_n, unknown_player_rating=unknown_player_rating)
        np1_valid = np1.drop_nulls(subset=_OFF + _DEF)
        pp = predict_points(X_np1, fit_n)
        p_pred, p_act = _team_game_margins(np1_valid, pp)
        if p_act.size > 1 and np.std(p_pred) > 0:
            out_corrs.append(float(np.corrcoef(p_pred, p_act)[0, 1]))
            out_rmses.append(_rmse(p_pred, p_act))
        # rating persistence
        ratings_n = _fit_ratings(model, n)
        ratings_np1 = _fit_ratings(model, np1)
        shared = sorted(set(ratings_n) & set(ratings_np1))
        if len(shared) >= 3:
            va = np.array([ratings_n[p] for p in shared])
            vb = np.array([ratings_np1[p] for p in shared])
            if np.std(va) > 0 and np.std(vb) > 0:
                rate_corrs.append(float(np.corrcoef(va, vb)[0, 1]))
            shared_counts.append(len(shared))
        # coverage: fraction of N+1 lineup ids seen in N
        seen = set(pids_n)
        np1_ids = np1_valid.select(_OFF + _DEF).to_numpy().ravel()
        covs.append(100.0 * np.mean([int(x) in seen for x in np1_ids]) if np1_ids.size else 0.0)

    def _mean(xs: list[float]) -> float:
        return float(np.mean(xs)) if xs else float("nan")

    return CrossSeasonResult(
        outcome_corr=_mean(out_corrs),
        outcome_rmse=_mean(out_rmses),
        rating_corr=_mean(rate_corrs),
        coverage_pct=_mean(covs),
        n_shared_players=int(np.sum(shared_counts)) if shared_counts else 0,
    )


@dataclass(frozen=True)
class CalibrationResult:
    """Empirical coverage of a posterior model's credible intervals.

    Attributes:
        levels: The nominal coverage levels requested (e.g. ``[0.5, 0.9]``).
        coverage: Empirical fraction of held-out player ratings falling inside
            the credible interval at each corresponding level in ``levels``.
        n_players: Number of players shared across both game halves (the basis
            for coverage computation).
    """

    levels: list[float]
    coverage: list[float]
    n_players: int


def calibration(
    model: AnyModel,
    possessions: pl.DataFrame,
    *,
    levels: tuple[float, ...] = (0.5, 0.8, 0.9, 0.95),
    seed: int = 0,
) -> CalibrationResult | None:
    """Oracle ④ (forward-looking hook): empirical coverage of the model's intervals.

    Fits the full frame; if the fit has no ``posterior`` (point model) returns
    ``None`` (n/a). Otherwise splits games in half, treats each player's half-B
    rating as the held-out "truth", forms central credible intervals from the
    half-A posterior at each level, and reports the fraction of players whose
    truth falls inside — the calibration curve.

    Args:
        model: A harness model (``RapmModel``/``RatingsModel``/``PriorModel``);
            must emit ``FitResult.posterior`` (an ``(S, 2P)`` sample array) to
            produce a non-``None`` result.
        possessions: A season (or multi-game) possession+lineup frame with
            ``game_id``, ``offense_team_id``, ``points``, and the ten lineup
            columns (``off_player_1..5``, ``def_player_1..5``).
        levels: Nominal coverage levels to evaluate (default
            ``(0.5, 0.8, 0.9, 0.95)``).
        seed: RNG seed for the game shuffle (default 0 for determinism).

    Returns:
        ``CalibrationResult`` with the empirical coverage curve, or ``None``
        when the model is a point estimator (``posterior`` is ``None``) or when
        fewer than 3 players are shared between the two game halves.
    """
    if possessions.is_empty():
        return None
    games = sorted(
        possessions["game_id"].unique().to_list()
    )  # sort: polars unique() order isn't guaranteed stable across calls
    rng = np.random.default_rng(seed)
    rng.shuffle(games)
    mid = len(games) // 2
    a = possessions.filter(pl.col("game_id").is_in(games[:mid]))
    b = possessions.filter(pl.col("game_id").is_in(games[mid:]))
    fit_a, pids_a = _fit_on(model, a)
    if not pids_a:
        return None
    if fit_a.posterior is None:
        return None
    P = len(pids_a)
    post_total = fit_a.posterior[:, :P] - fit_a.posterior[:, P:]  # (S, P) total-impact posterior
    truth_b = _fit_ratings(model, b)
    shared = [(k, p) for k, p in enumerate(pids_a) if p in truth_b]
    if len(shared) < 3:
        return None
    cover: list[float] = []
    for lvl in levels:
        lo_q, hi_q = (1 - lvl) / 2, 1 - (1 - lvl) / 2
        hits = 0
        for k, p in shared:
            lo, hi = np.quantile(post_total[:, k], [lo_q, hi_q])
            if lo <= truth_b[p] <= hi:
                hits += 1
        cover.append(hits / len(shared))
    return CalibrationResult(levels=list(levels), coverage=cover, n_players=len(shared))


@dataclass(frozen=True)
class ExternalValidityResult:
    """Concurrent-validity correlation of model ratings against a published oracle metric.

    Attributes:
        corr: Pearson correlation of the model's rating column against the
            oracle's value column, over matched rows. ``nan`` when fewer
            than 3 rows matched.
        n_matched: Number of rows successfully joined (ratings <-> oracle).
        coverage_pct: ``100 * n_matched / len(ratings)`` -- how much of the
            model's player population the oracle covers. ``0.0`` when
            ``ratings`` is empty.
        permutation_p95: 95th percentile of ``|corr|`` over ``n_permutations``
            random shuffles of the oracle's matched value column -- a
            self-computed null-correlation ceiling. The spec deliberately
            avoids a hardcoded floor constant; compare ``corr`` against this
            instead. ``nan`` when fewer than 3 rows matched.
        join: The join strategy used (``"id"`` or ``"name"``).
    """

    corr: float
    n_matched: int
    coverage_pct: float
    permutation_p95: float
    join: str


def _oracle_key(join: str, id_col: str, name_col: str) -> pl.Expr:
    if join == "id":
        return pl.col(id_col).cast(pl.Int64)
    return pl.col(name_col).map_elements(normalize_player_name, return_dtype=pl.Utf8)


def external_validity(
    ratings: pl.DataFrame,
    oracle: pl.DataFrame,
    *,
    rating_col: str,
    oracle_col: str,
    join: str = "id",
    ratings_id_col: str = "player_id",
    oracle_id_col: str = "player_id",
    ratings_name_col: str = "player_name",
    oracle_name_col: str = "player_name",
    n_permutations: int = 200,
    seed: int = 0,
) -> ExternalValidityResult:
    """Oracle 5: correlate a model's ratings against a published external metric.

    ``join="id"`` inner-joins on ``ratings_id_col``/``oracle_id_col`` (both
    cast to Int64 defensively, per the project's join-key dtype discipline).
    ``join="name"`` normalizes both name columns with
    :func:`~sportsdataverse.nba.nba_oracle_data.normalize_player_name` and
    inner-joins on the normalized key -- the DARKO-family case: no shared id,
    a brittle display-name join whose ``coverage_pct`` is the signal to watch.

    Args:
        ratings: The model's own per-player ratings frame (from ``nba_rapm``,
            ``nba_adj_rapm``, ``nba_spm``, ``nba_darko``, etc.).
        oracle: A tidy oracle frame from one of the ``nba_oracle_data`` loaders.
        rating_col: Column in ``ratings`` holding the model's rating value.
        oracle_col: Column in ``oracle`` holding the published metric value.
        join: ``"id"`` (default) or ``"name"``.
        ratings_id_col: Player-id column name in ``ratings`` (``join="id"``).
        oracle_id_col: Player-id column name in ``oracle`` (``join="id"``).
        ratings_name_col: Player-name column name in ``ratings`` (``join="name"``).
        oracle_name_col: Player-name column name in ``oracle`` (``join="name"``).
        n_permutations: Number of random shuffles for the self-computed null ceiling.
        seed: RNG seed for the permutation shuffle.

    Returns:
        ``ExternalValidityResult``. ``corr`` and ``permutation_p95`` are
        ``nan`` when fewer than 3 rows matched; ``coverage_pct`` is ``0.0``
        when ``ratings`` is empty.

    Raises:
        ValueError: If ``join`` is not ``"id"`` or ``"name"``.

    Example:
        Validate plain RAPM against Ryan Davis' published RAPM column::

            import polars as pl
            from sportsdataverse.nba.nba_oracle_data import load_rapm_ryan_davis
            from sportsdataverse.nba.nba_model_validation import external_validity

            oracle = load_rapm_ryan_davis(f"{oracle_dir}/rapm_ryan_davis.csv").filter(
                pl.col("season") == "2022-23"
            )
            res = external_validity(ratings, oracle, rating_col="rapm", oracle_col="RAPM")
            print(res.corr, res.coverage_pct)

        A name-keyed family (DARKO)::

            res = external_validity(
                ratings, darko_oracle, rating_col="projected_rating", oracle_col="dpm",
                join="name", ratings_name_col="player_name", oracle_name_col="player_name",
            )
    """
    if join not in ("id", "name"):
        raise ValueError(f"join must be 'id' or 'name', got {join!r}")
    if ratings.is_empty():
        return ExternalValidityResult(float("nan"), 0, 0.0, float("nan"), join)

    left = ratings.select(
        _oracle_key(join, ratings_id_col, ratings_name_col).alias("_key"),
        pl.col(rating_col).cast(pl.Float64).alias("_rating"),
    )
    right = oracle.select(
        _oracle_key(join, oracle_id_col, oracle_name_col).alias("_key"),
        pl.col(oracle_col).cast(pl.Float64).alias("_oracle"),
    )
    matched = left.join(right, on="_key", how="inner").drop_nulls(["_rating", "_oracle"])
    n_matched = matched.height
    coverage = 100.0 * n_matched / ratings.height

    if n_matched < 3:
        return ExternalValidityResult(float("nan"), n_matched, coverage, float("nan"), join)

    a = matched["_rating"].to_numpy()
    b = matched["_oracle"].to_numpy()
    corr = float(np.corrcoef(a, b)[0, 1]) if np.std(a) > 0 and np.std(b) > 0 else 0.0

    rng = np.random.default_rng(seed)
    perm_corrs: np.ndarray = np.empty(n_permutations, dtype=np.float64)
    for i in range(n_permutations):
        shuffled = rng.permutation(b)
        perm_corrs[i] = np.corrcoef(a, shuffled)[0, 1] if np.std(a) > 0 else 0.0
    permutation_p95 = float(np.quantile(np.abs(perm_corrs), 0.95))

    return ExternalValidityResult(corr, n_matched, coverage, permutation_p95, join)


_TEAM_A, _TEAM_B = 100, 200


def _synthetic_possessions(
    o_ratings: dict[int, float],
    d_ratings: dict[int, float],
    *,
    n_games: int,
    poss_per_game: int,
    noise_sd: float,
    seed: int,
    base_points: float = 1.0,
    start_date: datetime.date | None = None,
) -> pl.DataFrame:
    """Generate possessions from KNOWN player ratings (the meta-oracle ground truth).

    Two teams (A=100 players are the first half of the id set, B=200 the second
    half). Each possession draws 5 offense from the possessing team and 5 defense
    from the opponent; expected points = ``base_points + sum(o) - sum(d)`` on the
    per-possession scale, observed = expected + Gaussian(0, ``noise_sd``), clamped
    at 0. Each game, both teams take ``poss_per_game`` offensive possessions.

    Args:
        o_ratings: player_id -> per-possession offensive rating.
        d_ratings: player_id -> per-possession defensive rating.
        n_games: Number of games to simulate.
        poss_per_game: Offensive possessions per team per game.
        noise_sd: Standard deviation of Gaussian observation noise.
        seed: Integer seed for the ``np.random.default_rng`` generator.
        base_points: League-average points per possession baseline.
        start_date: When given, attaches a ``game_date: pl.Date`` column, one
            calendar day apart per game index (``SYN00000`` -> ``start_date``,
            ``SYN00001`` -> ``start_date + 1 day``, ...) -- enables Oracle 6
            (``walk_forward``) tests. ``None`` (default) omits the column
            entirely, preserving byte-identical behavior for every existing
            Oracle 1-4 test that doesn't pass it.

    Returns:
        A possession+lineup frame (``game_id``/``offense_team_id``/``points``/
        ``off_player_1..5``/``def_player_1..5``), ``2 * n_games * poss_per_game`` rows.
        Includes a ``game_date`` column iff ``start_date`` is given.
    """
    rng = np.random.default_rng(seed)
    ids = sorted(o_ratings)
    half = len(ids) // 2
    team_players: dict[int, list[int]] = {_TEAM_A: ids[:half], _TEAM_B: ids[half:]}
    rows: list[dict] = []
    for g in range(n_games):
        gid = f"SYN{g:05d}"
        for off_team, def_team in ((_TEAM_A, _TEAM_B), (_TEAM_B, _TEAM_A)):
            for _ in range(poss_per_game):
                off5 = rng.choice(team_players[off_team], size=5, replace=False)
                def5 = rng.choice(team_players[def_team], size=5, replace=False)
                mu = base_points + sum(o_ratings[int(p)] for p in off5) - sum(d_ratings[int(p)] for p in def5)
                pts = max(0.0, mu + rng.normal(0.0, noise_sd))
                row: dict = {"game_id": gid, "offense_team_id": off_team, "points": round(pts)}
                for i in range(5):
                    row[f"off_player_{i + 1}"] = int(off5[i])
                    row[f"def_player_{i + 1}"] = int(def5[i])
                rows.append(row)
    schema: dict[str, pl.DataType] = {
        "game_id": pl.Utf8,
        "offense_team_id": pl.Int64,
        "points": pl.Int64,
        **dict.fromkeys(_OFF + _DEF, pl.Int64),
    }
    df = pl.DataFrame(rows, schema=schema)
    if start_date is not None:
        game_dates = {f"SYN{g:05d}": start_date + datetime.timedelta(days=g) for g in range(n_games)}
        df = df.with_columns(pl.col("game_id").replace_strict(game_dates, return_dtype=pl.Date).alias("game_date"))
    return df


@dataclass(frozen=True)
class WalkForwardResult:
    """Oracle 6: walk-forward ("predict tomorrow") retrodiction over a season timeline.

    Attributes:
        game_margin_rmse: RMSE of predicted vs actual per-(game, team) margins,
            pooled across all checkpoints -- the model refit through each
            checkpoint date, predicting the following ``horizon_days`` window.
        game_margin_corr: Pearson correlation of the same pooled predictions.
        carry_forward_rmse: RMSE using the PRIOR checkpoint's fit (no refit)
            applied to the current window -- isolates whether refitting
            through each checkpoint actually helps. ``nan`` when fewer than
            2 checkpoints produce a valid window.
        random_fold_rmse: Oracle 1's (``retrodiction``) pooled game-margin
            RMSE on the same possessions -- the non-time-ordered baseline.
        n_checkpoints: Number of checkpoint dates that produced a
            non-degenerate (train, test) split.
        n_test_games: Total distinct game_ids evaluated across all checkpoints.
    """

    game_margin_rmse: float
    game_margin_corr: float
    carry_forward_rmse: float
    random_fold_rmse: float
    n_checkpoints: int
    n_test_games: int


def _default_checkpoints(
    possessions: pl.DataFrame, *, horizon_days: int, min_games_before_first: int
) -> list[datetime.date]:
    """Derive a checkpoint-date grid: every ``horizon_days`` starting at the
    ``min_games_before_first``-th distinct game_date (spec default: ~game 15)."""
    dates: list[datetime.date] = sorted(possessions.select("game_date").unique()["game_date"].to_list())
    if len(dates) <= min_games_before_first:
        return []
    start, end = dates[min_games_before_first], dates[-1]
    checkpoints: list[datetime.date] = []
    d = start
    while d <= end:
        checkpoints.append(d)
        d = d + datetime.timedelta(days=horizon_days)
    return checkpoints


def _walk_windows(
    possessions: pl.DataFrame, dates: list[datetime.date], horizon_days: int
) -> _Iterator[tuple[pl.DataFrame, pl.DataFrame]]:
    """Skip empty windows, retaining incomplete lineups until after the checkpoint fit."""
    game_date = pl.col("game_date")
    for checkpoint in dates:
        end = checkpoint + datetime.timedelta(days=horizon_days)
        train = possessions.filter(game_date <= checkpoint)
        test = possessions.filter((game_date > checkpoint) & (game_date <= end))
        if not train.is_empty() and not test.is_empty():
            yield train, test


def _window_margins(test: pl.DataFrame, fit: FitResult, player_ids: list[int]) -> tuple[np.ndarray, np.ndarray]:
    """Map test possessions to this fit's player columns, including carry-forward fits."""
    design, _ = _design_with_ids(test, player_ids)
    return _team_game_margins(test, predict_points(design, fit))


def walk_forward(
    model: AnyModel,
    possessions: pl.DataFrame,
    *,
    checkpoint_dates: list[datetime.date] | None = None,
    horizon_days: int = 14,
    min_games_before_first_checkpoint: int = 15,
) -> WalkForwardResult:
    """Oracle 6: time-ordered "predict tomorrow" retrodiction.

    For each checkpoint date D: fit on games with ``game_date <= D``, predict
    games with ``D < game_date <= D + horizon_days``, aggregate to
    per-(game, team) margins -- reusing :func:`_fit_on` / :func:`_design_with_ids`
    / :func:`predict_points` / :func:`_team_game_margins` (the same machinery
    :func:`retrodiction` uses). ``carry_forward_rmse`` reapplies the PREVIOUS
    checkpoint's fit (no refit) to the current window. ``random_fold_rmse`` is
    :func:`retrodiction`'s pooled game-margin RMSE on the same possessions.

    Args:
        model: A harness model (``RapmModel``/``RatingsModel``/``PriorModel``).
        possessions: A season possession+lineup frame with ``game_date`` (from
            ``compile_nba_season``), ``game_id``, ``offense_team_id``,
            ``points``, and the ten lineup columns.
        checkpoint_dates: Explicit checkpoint grid; derived from
            ``possessions`` via ``horizon_days``/``min_games_before_first_checkpoint``
            when ``None`` (default).
        horizon_days: Days-ahead prediction window per checkpoint (default 14).
        min_games_before_first_checkpoint: Distinct-game-date index of the
            first checkpoint when deriving the default grid (default 15,
            "~game 15 of the season").

    Returns:
        ``WalkForwardResult``. All metrics ``nan`` and counts ``0`` when
        ``possessions`` is empty, lacks a ``game_date`` column, or the
        derived/given grid produces zero non-degenerate checkpoints.

    Example:
        Walk-forward a season with the default 14-day cadence::

            from sportsdataverse.nba.nba_model_validation import RidgeRapmModel, walk_forward
            res = walk_forward(RidgeRapmModel(), season_possessions)
            print(res.game_margin_rmse, res.carry_forward_rmse, res.random_fold_rmse)
    """
    if possessions.is_empty() or "game_date" not in possessions.columns:
        return WalkForwardResult(float("nan"), float("nan"), float("nan"), float("nan"), 0, 0)

    dates = checkpoint_dates
    if dates is None:
        dates = _default_checkpoints(
            possessions, horizon_days=horizon_days, min_games_before_first=min_games_before_first_checkpoint
        )

    pred_m: list[np.ndarray] = []
    act_m: list[np.ndarray] = []
    cf_pred: list[np.ndarray] = []
    cf_act: list[np.ndarray] = []
    evaluated_games: set = set()
    prior_fit: FitResult | None = None
    prior_pids: list[int] | None = None

    for train, test in _walk_windows(possessions, dates, horizon_days):
        fit, pids = _fit_on(model, train)
        if not pids:
            continue
        test_valid = test.drop_nulls(subset=_OFF + _DEF)
        if test_valid.is_empty():
            prior_fit, prior_pids = fit, pids
            continue

        p_pred, p_act = _window_margins(test_valid, fit, pids)
        pred_m.append(p_pred)
        act_m.append(p_act)
        evaluated_games |= set(test_valid["game_id"].unique().to_list())

        if prior_fit is not None and prior_pids is not None:
            cfp_pred, cfp_act = _window_margins(test_valid, prior_fit, prior_pids)
            cf_pred.append(cfp_pred)
            cf_act.append(cfp_act)

        prior_fit, prior_pids = fit, pids

    if not pred_m:
        return WalkForwardResult(float("nan"), float("nan"), float("nan"), float("nan"), 0, 0)

    P = np.concatenate(pred_m)
    A = np.concatenate(act_m)
    corr = float(np.corrcoef(P, A)[0, 1]) if P.size > 1 and np.std(P) > 0 else 0.0
    carry_rmse = _rmse(np.concatenate(cf_pred), np.concatenate(cf_act)) if cf_pred else float("nan")
    random_fold = retrodiction(model, possessions, k_folds=5, seed=0).game_margin_rmse

    return WalkForwardResult(
        game_margin_rmse=_rmse(P, A),
        game_margin_corr=corr,
        carry_forward_rmse=carry_rmse,
        random_fold_rmse=random_fold,
        n_checkpoints=len(pred_m),
        n_test_games=len(evaluated_games),
    )


# ---------------------------------------------------------------------------
# Task 7: validate_model orchestrator + ValidationReport + render_report
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ValidationReport:
    """Holds all oracle results for a single model evaluation run.

    Attributes:
        model_name: Human-readable label for the model being evaluated.
        n_seasons: Number of season frames supplied to ``validate_model``.
        retrodiction: Result from Oracle 1, or ``None`` if not selected.
        reliability: Result from Oracle 2, or ``None`` if not selected.
        cross_season: Result from Oracle 3, or ``None`` if not selected.
        calibration: Result from Oracle 4, or ``None`` if not selected or
            the model is a point estimator.
        external: Result from Oracle 5 (``external_validity``), or ``None``
            if not selected.
        walk_forward: Result from Oracle 6 (``walk_forward``), or ``None``
            if not selected.

    Example:
        ``ValidationReport`` is returned by ``validate_model``; access fields directly::

            from sportsdataverse.nba.nba_model_validation import (
                RidgeRapmModel, validate_model,
            )

            # season_frames is a list[pl.DataFrame] of possession stints per season
            rep = validate_model(RidgeRapmModel(), season_frames, model_name="plain_rapm")
            print(rep.model_name)                        # "plain_rapm"
            print(rep.n_seasons)                         # len(season_frames)
            print(rep.retrodiction.game_margin_rmse)     # float
            print(rep.reliability.spearman_brown)        # float
            print(rep.calibration)                       # None — point estimator
    """

    model_name: str
    n_seasons: int
    retrodiction: RetrodictionResult | None = None
    reliability: ReliabilityResult | None = None
    cross_season: CrossSeasonResult | None = None
    calibration: CalibrationResult | None = None
    external: ExternalValidityResult | None = None
    walk_forward: WalkForwardResult | None = None


def _pool_seasons(season_frames: list[pl.DataFrame]) -> pl.DataFrame:
    if not season_frames:
        return pl.DataFrame(schema={"game_id": pl.Utf8})
    return pl.concat(season_frames, how="diagonal_relaxed")


def _external_comparison(
    ratings: pl.DataFrame | None,
    oracle: pl.DataFrame | None,
    rating_col: str,
    oracle_col: str,
    join: str,
    seed: int,
) -> ExternalValidityResult:
    if ratings is None or oracle is None:
        raise ValueError("oracles includes 'external' but external_ratings/external_oracle were not provided")
    return external_validity(ratings, oracle, rating_col=rating_col, oracle_col=oracle_col, join=join, seed=seed)


def validate_model(
    model: AnyModel,
    season_frames: list[pl.DataFrame],
    *,
    model_name: str = "model",
    oracles: tuple[str, ...] = ("retrodiction", "reliability", "cross_season", "calibration"),
    seed: int = 0,
    external_ratings: pl.DataFrame | None = None,
    external_oracle: pl.DataFrame | None = None,
    external_rating_col: str = "rating",
    external_oracle_col: str = "oracle_value",
    external_join: str = "id",
    walk_forward_horizon_days: int = 14,
    walk_forward_min_games: int = 15,
    reliability_prior_for: PriorBuilder | None = None,
) -> ValidationReport:
    """Run the selected oracles and assemble a ``ValidationReport``.

    ``retrodiction``/``reliability``/``calibration`` run on the pooled possessions
    (all seasons concatenated); ``cross_season`` runs on the ordered per-season
    frames. Any oracle not selected is left ``None``.

    Args:
        model: A fitted or unfitted RAPM-family estimator (``fit(X, y)`` protocol).
        season_frames: Ordered list of per-season possession frames.  All frames
            are concatenated into a single pooled frame for Oracles 1, 2, and 4.
        model_name: Label written into the returned report and markdown card.
        oracles: Tuple of oracle names to run.  Omit a name to skip that oracle
            and leave its result field ``None``.  Accepts ``"external"`` and
            ``"walk_forward"`` in addition to the four original names; the
            default tuple is unchanged, so existing callers are unaffected.
        seed: RNG seed forwarded to each oracle for determinism.
        external_ratings: The model's own ratings frame -- required when
            ``"external"`` is in ``oracles``.
        external_oracle: A loaded oracle frame (from ``nba_oracle_data``) --
            required when ``"external"`` is in ``oracles``.
        external_rating_col: Rating column name in ``external_ratings``.
        external_oracle_col: Value column name in ``external_oracle``.
        external_join: ``"id"`` or ``"name"``, forwarded to ``external_validity``.
        walk_forward_horizon_days: Forwarded to ``walk_forward``.
        walk_forward_min_games: Forwarded to ``walk_forward`` as
            ``min_games_before_first_checkpoint``.
        reliability_prior_for: Forwarded to ``reliability`` as ``prior_for``: a separate prior for each half.

    Returns:
        A ``ValidationReport`` whose fields are populated for every selected oracle
        and ``None`` for every skipped oracle.

    Raises:
        ValueError: If ``"external"`` is in ``oracles`` but ``external_ratings``
            or ``external_oracle`` is ``None``.

    Example:
        Run all four oracles on a single season::

            from sportsdataverse.nba.nba_model_validation import (
                RidgeRapmModel, validate_model,
            )

            # season_frames is a list[pl.DataFrame] of possession stints
            rep = validate_model(RidgeRapmModel(), season_frames, model_name="plain_rapm")
            print(rep.retrodiction.game_margin_rmse)   # out-of-sample margin RMSE
            print(rep.reliability.spearman_brown)      # split-half Spearman-Brown
            print(rep.calibration)                     # None — RidgeRapmModel has no posterior

        Skip slow oracles when iterating quickly::

            rep = validate_model(
                RidgeRapmModel(), season_frames,
                oracles=("retrodiction", "reliability"),
            )
            print(rep.cross_season)   # None — not selected
    """
    pooled = _pool_seasons(season_frames)
    external_result = None
    if "external" in oracles:
        external_result = _external_comparison(
            external_ratings, external_oracle, external_rating_col, external_oracle_col, external_join, seed
        )
    walk_forward_result: WalkForwardResult | None = None
    if "walk_forward" in oracles:
        walk_forward_result = walk_forward(
            model,
            pooled,
            horizon_days=walk_forward_horizon_days,
            min_games_before_first_checkpoint=walk_forward_min_games,
        )
    return ValidationReport(
        model_name=model_name,
        n_seasons=len(season_frames),
        retrodiction=retrodiction(model, pooled, seed=seed) if "retrodiction" in oracles else None,
        reliability=reliability(model, pooled, seed=seed, prior_for=reliability_prior_for)
        if "reliability" in oracles
        else None,
        cross_season=cross_season(model, season_frames) if "cross_season" in oracles else None,
        calibration=calibration(model, pooled, seed=seed) if "calibration" in oracles else None,
        external=external_result,
        walk_forward=walk_forward_result,
    )


def render_report(report: ValidationReport) -> str:
    """Render a ``ValidationReport`` as a human-readable markdown validation card.

    Args:
        report: A populated ``ValidationReport`` from ``validate_model``.

    Returns:
        A multi-section markdown string with one ``##`` heading per oracle.
        Sections whose oracle result is ``None`` (either skipped or not
        applicable for a point-estimate model) are rendered as ``- n/a``.

    Example:
        Print a full markdown card after running validation::

            from sportsdataverse.nba.nba_model_validation import (
                RidgeRapmModel, validate_model, render_report,
            )

            rep = validate_model(RidgeRapmModel(), season_frames, model_name="plain_rapm")
            md = render_report(rep)
            print(md)

        Capture the markdown string for downstream use::

            with open("validation_card.md", "w") as f:
                f.write(render_report(rep))
    """
    L: list[str] = [
        f"# Validation report — `{report.model_name}`",
        f"\n_{report.n_seasons} season(s)_\n",
    ]
    r = report.retrodiction
    L.append("## Retrodiction (Oracle 1)")
    L.append(
        f"- game-margin RMSE: **{r.game_margin_rmse:.3f}** (baseline {r.baseline_rmse:.3f}); "
        f"corr **{r.game_margin_corr:.3f}**; poss-RMSE {r.poss_rmse:.3f}; "
        f"test games {r.n_test_games}"
        if r
        else "- n/a"
    )
    rel = report.reliability
    L.append("## Split-half reliability (Oracle 2)")
    L.append(
        f"- split-half corr **{rel.split_half_corr:.3f}**, Spearman-Brown "
        f"**{rel.spearman_brown:.3f}** ({rel.n_shared_players} shared players)"
        if rel
        else "- n/a"
    )
    cs = report.cross_season
    L.append("## Cross-season predictivity (Oracle 3)")
    L.append(
        f"- rating corr **{cs.rating_corr:.3f}**, outcome corr {cs.outcome_corr:.3f}, coverage {cs.coverage_pct:.1f}%"
        if cs
        else "- n/a"
    )
    cal = report.calibration
    L.append("## Interval calibration (Oracle 4)")
    L.append(
        "- n/a (point-estimate model — no posterior)"
        if cal is None
        else "- " + ", ".join(f"{int(lvl * 100)}%→{c:.2f}" for lvl, c in zip(cal.levels, cal.coverage, strict=True))
    )
    ext = report.external
    L.append("## External concurrent validity (Oracle 5)")
    L.append(
        f"- corr **{ext.corr:.3f}** (permutation p95 {ext.permutation_p95:.3f}); "
        f"{ext.n_matched} matched ({ext.coverage_pct:.1f}% coverage, {ext.join}-join)"
        if ext
        else "- n/a"
    )
    wf = report.walk_forward
    L.append("## Walk-forward retrodiction (Oracle 6)")
    L.append(
        f"- RMSE **{wf.game_margin_rmse:.3f}** (carry-forward {wf.carry_forward_rmse:.3f}, "
        f"random-fold {wf.random_fold_rmse:.3f}); corr {wf.game_margin_corr:.3f}; "
        f"{wf.n_checkpoints} checkpoints, {wf.n_test_games} test games"
        if wf
        else "- n/a"
    )
    return "\n".join(L) + "\n"
