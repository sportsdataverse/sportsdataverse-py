"""Trained SPM: box-score features regressed onto our RAPM target (per-100)."""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import numpy.typing as _npt
import pandas as pd
import polars as pl
from sklearn.linear_model import Ridge

from sportsdataverse.nba.nba_box_logs import _STATS, box_features
from sportsdataverse.nba.nba_model_validation import RatingsFit

SPM_FEATURES: list[str] = list(_STATS)
#: :func:`train_spm`'s default ridge penalty, for its default equal-weight fit: the value every published
#: ``player_impact`` SPM was trained with.
SPM_ALPHA: float = 100.0
#: The penalty for the minute-weighted alternative (``train_spm(..., weight="min",
#: alpha=SPM_ALPHA_WEIGHTED)``), which is NOT the default and is not published. Fitted by
#: ``tools/fit_adj_rapm_penalty.py spm`` (run 2026-11-26): the grid point minimizing the player-grouped
#: 5-fold CV error of the minute-weighted fit on each season's own plain RAPM, summed over the complete
#: regular seasons from 1997 (NBA through 2025-26, WNBA through 2026; 30 each). NBA picks 30; WNBA picks
#: 100, and its error at 30 is 0.21% above that minimum, so both leagues share 30. The curve is flat below
#: it (alpha 0 is 0.3% worse in the NBA, 2.8% in the WNBA) and rises past it (300: +4.4% / +2.2%). The
#: weighted fit tracks next season's RAPM better (Spearman NBA 0.493 vs 0.358, 2024 -> 2025), but as the
#: adjusted-RAPM prior it fails the NBA producer's ``r_rapm_adj_min`` publish floor in 11 seasons, so it
#: stays opt-in (2026-11-26).
SPM_ALPHA_WEIGHTED: float = 30.0


@dataclass(frozen=True)
class SpmCoefficients:
    """Fitted SPM coefficients (box features -> offense/defense RAPM, per-100).

    Attributes:
        o_coef: Coefficient vector for the offense regression (shape ``[n_features]``).
        d_coef: Coefficient vector for the defense regression (shape ``[n_features]``).
        o_intercept: Intercept for the offense regression.
        d_intercept: Intercept for the defense regression.
        feature_names: Ordered list of feature column names corresponding to the
            coefficient vectors.
    """

    o_coef: np.ndarray
    d_coef: np.ndarray
    o_intercept: float
    d_intercept: float
    feature_names: list[str]


def _feature_matrix(box_features: pl.DataFrame, feature_names: list[str]) -> _npt.NDArray[np.float64]:
    """Select one column per coefficient in fitted order, independent of the input column order."""
    ordered = box_features.select(feature_names)
    if ordered.columns != list(feature_names):
        raise ValueError("SPM features must identify individual columns in coefficient order")
    matrix: _npt.NDArray[np.float64] = ordered.to_numpy().astype(np.float64)
    return matrix


def train_spm(
    box_features: pl.DataFrame,
    rapm_target: pl.DataFrame,
    *,
    feature_names: list[str] | None = None,
    alpha: float = SPM_ALPHA,
    weight: str | None = None,
) -> SpmCoefficients:
    """Ridge-fit box features onto ``o_rapm`` and ``d_rapm`` (two regressions).

    The two models share the same feature matrix but separate target vectors,
    producing independent offense and defense coefficient vectors.

    The default fits every row with the same weight at :data:`SPM_ALPHA`, the fit behind every
    published ``player_impact`` SPM. ``weight="min", alpha=SPM_ALPHA_WEIGHTED`` is the opt-in
    minute-weighted alternative. Low-minute players' per-100 rates and RAPM targets are both
    noisy, so weighting by minutes widens the SPM (its spread about doubles). It is not the default
    because, as the adjusted-RAPM prior, it fails the NBA producer's publish floor (see
    :data:`SPM_ALPHA_WEIGHTED`).

    Args:
        box_features: Per-player per-100 features.  Must contain ``player_id``
            and every column in *feature_names*.
        rapm_target: Per-player RAPM target frame with columns
            ``player_id``, ``o_rapm``, and ``d_rapm``.  Only the rows whose
            ``player_id`` appears in *box_features* are used (inner join).
        feature_names: Ordered list of feature columns to regress on.
            Defaults to ``SPM_FEATURES`` (= ``_STATS`` from ``nba_box_logs``).
        alpha: Ridge regularization strength (``sklearn.linear_model.Ridge``) on the raw
            per-100 features (with any weights normalized to mean 1). Defaults to
            :data:`SPM_ALPHA`; pass :data:`SPM_ALPHA_WEIGHTED` with ``weight="min"``.
            Lower values approach OLS; higher values shrink toward zero.
        weight: ``None`` (the default) fits every row with the same weight. Otherwise, the
            column (of *box_features*, or of *rapm_target* when *box_features* lacks it)
            holding each row's sample weight, e.g. ``"min"`` or ``"off_poss"``.

    Returns:
        ``SpmCoefficients`` with offense and defense coefficient vectors,
        intercepts, and the ordered ``feature_names``.

    Raises:
        ValueError: If *feature_names* lists a column absent from *box_features*,
            *rapm_target* is missing required columns, or the *weight* column is
            missing, negative, non-finite or sums to zero over the joined rows.

    Example:
        Fit on pooled multi-season features + RAPM::

            from sportsdataverse.nba import train_spm
            coef = train_spm(box_feats, rapm_ratings)

        With custom regularization, or the minute-weighted alternative::

            coef = train_spm(box_feats, rapm_ratings, alpha=50.0)
            coef_weighted = train_spm(box_feats, rapm_ratings, weight="min", alpha=SPM_ALPHA_WEIGHTED)
    """
    names: list[str] = feature_names if feature_names is not None else SPM_FEATURES
    missing_feats = [c for c in names if c not in box_features.columns]
    if missing_feats:
        raise ValueError(f"box_features is missing feature columns: {missing_feats}")
    required_target = ["player_id", "o_rapm", "d_rapm"]
    missing_target = [c for c in required_target if c not in rapm_target.columns]
    if missing_target:
        raise ValueError(f"rapm_target is missing required columns: {missing_target}")
    target_cols = ["player_id", "o_rapm", "d_rapm"]
    if weight is not None and weight not in box_features.columns:
        if weight not in rapm_target.columns:
            raise ValueError(f"weight column {weight!r} is in neither box_features nor rapm_target")
        target_cols.append(weight)
    joined = box_features.join(rapm_target.select(target_cols), on="player_id", how="inner")
    X = _feature_matrix(joined, names)
    o_y = joined["o_rapm"].to_numpy().astype(np.float64)
    d_y = joined["d_rapm"].to_numpy().astype(np.float64)
    w = None
    if weight is not None:
        w = joined[weight].cast(pl.Float64).fill_null(np.nan).to_numpy()
        if not (np.isfinite(w).all() and (w >= 0).all() and w.sum() > 0):
            raise ValueError(f"weight column {weight!r} must be finite, non-negative and not all zero")
        w = w / w.mean()
    o_model = Ridge(alpha=alpha).fit(X, o_y, sample_weight=w)
    d_model = Ridge(alpha=alpha).fit(X, d_y, sample_weight=w)
    return SpmCoefficients(
        o_coef=np.asarray(o_model.coef_, dtype=np.float64),
        d_coef=np.asarray(d_model.coef_, dtype=np.float64),
        o_intercept=float(o_model.intercept_),
        d_intercept=float(d_model.intercept_),
        feature_names=list(names),
    )


def nba_spm(
    box_features: pl.DataFrame,
    coefficients: SpmCoefficients,
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Apply fitted SPM coefficients to per-100 box features -> OSPM/DSPM/SPM.

    Applies a linear scoring rule:

    .. code-block:: text

        ospm = X @ o_coef + o_intercept
        dspm = X @ d_coef + d_intercept
        spm  = ospm + dspm

    Args:
        box_features: Per-player per-100 features.  Must contain ``player_id``,
            every column in ``coefficients.feature_names``, ``min``, and ``gp``.
        coefficients: A ``SpmCoefficients`` instance from ``train_spm``.
        return_as_pandas: When ``True``, return a ``pandas.DataFrame`` instead of
            a ``polars.DataFrame``.

    Returns:
        Per-player frame with columns
        ``player_id`` (Int64), ``ospm`` (Float64), ``dspm`` (Float64),
        ``spm`` (Float64), ``min`` (Float64), ``gp`` (Int64).

    Example:
        Score a season::

            from sportsdataverse.nba import nba_spm
            ratings = nba_spm(box_feats, coef)
            print(ratings.sort("spm", descending=True).head())

        Pipeline next step::

            ratings.filter(pl.col("min") >= 500).sort("spm", descending=True)

        See Also:
            * `nba_rapm`_ — RAPM target the SPM is trained on
            * `hoopR`_ — companion R package for NBA data

        .. _nba_rapm: sportsdataverse.nba.nba_rapm
        .. _hoopR: https://hoopR.sportsdataverse.org
    """
    X = _feature_matrix(box_features, coefficients.feature_names)
    ospm = X @ coefficients.o_coef + coefficients.o_intercept
    dspm = X @ coefficients.d_coef + coefficients.d_intercept
    out = (
        box_features.select(["player_id", "min", "gp"])
        .with_columns(
            pl.col("player_id").cast(pl.Int64),
            pl.col("gp").cast(pl.Int64),
            pl.Series("ospm", ospm).cast(pl.Float64),
            pl.Series("dspm", dspm).cast(pl.Float64),
            pl.Series("spm", (ospm + dspm)).cast(pl.Float64),
        )
        .select(["player_id", "ospm", "dspm", "spm", "min", "gp"])
    )
    if return_as_pandas:
        return out.to_pandas()
    return out


class NbaSpmModel:
    """A ``RatingsModel`` that scores a fold via fitted SPM coefficients.

    Restricts its box aggregation to the fold's ``game_id`` (the leakage guard),
    then applies the (globally pre-fit) SPM coefficients.

    Args:
        coefficients: A ``SpmCoefficients`` instance from ``train_spm``.
        player_logs: Per-player-per-game box lines used to build fold features.
        team_logs: Per-team-per-game lines used to estimate per-game possessions.

    Example:
        Validate SPM head-to-head with plain RAPM::

            from sportsdataverse.nba import NbaSpmModel, train_spm
            from sportsdataverse.nba.nba_model_validation import validate_model
            model = NbaSpmModel(coef, logs["player"], logs["team"])
            report = validate_model(model, season_frames, model_name="spm")
    """

    def __init__(
        self,
        coefficients: SpmCoefficients,
        player_logs: pl.DataFrame,
        team_logs: pl.DataFrame,
    ) -> None:
        self._coef = coefficients
        self._player_logs = player_logs
        self._team_logs = team_logs

    def fit_ratings(self, possessions: pl.DataFrame) -> RatingsFit:
        """Aggregate the fold's box (restricted to its game_ids) and apply SPM coeffs.

        Args:
            possessions: The fold's possession+lineup frame.  Only the ``game_id``
                values it contains are used to filter ``player_logs`` and
                ``team_logs`` (the leakage guard).

        Returns:
            ``RatingsFit`` with ``o_ratings`` and ``d_ratings`` dicts mapping
            player_id to per-100 OSPM/DSPM. Returns empty dicts when no
            box features can be built from the fold's games.
        """
        game_ids = possessions["game_id"].unique().to_list()
        bf = box_features(self._player_logs, self._team_logs, game_ids=game_ids)
        if bf.is_empty():
            return RatingsFit(o_ratings={}, d_ratings={})
        scored = nba_spm(bf, self._coef)
        o = {int(p): float(v) for p, v in zip(scored["player_id"], scored["ospm"], strict=True)}
        d = {int(p): float(v) for p, v in zip(scored["player_id"], scored["dspm"], strict=True)}
        return RatingsFit(o_ratings=o, d_ratings=d)
