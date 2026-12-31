"""DARKO-style player projection: per-player Kalman filter + empirical aging curve."""

from __future__ import annotations

import logging
import math
from collections.abc import Generator
from dataclasses import dataclass, field

import numpy as np
import pandas as pd
import polars as pl
from scipy.optimize import minimize

_LOG = logging.getLogger(__name__)


@dataclass
class AgingCurve:
    """Empirical aging deltas: ``delta_by_age[a]`` = expected rating change aging a -> a+1."""

    delta_by_age: dict[int, float] = field(default_factory=dict)

    def delta(self, age: float) -> float:
        """Aging drift for a player of (rounded) ``age``; 0.0 outside the fitted range."""
        if not math.isfinite(age):
            raise ValueError("age must be finite")
        return float(self.delta_by_age.get(round(age), 0.0))


def fit_aging_curve(panel: pl.DataFrame, ages: pl.DataFrame, *, smooth: int = 3) -> AgingCurve:
    """Fit the aging curve by the delta method: avg YoY rating change grouped by starting age.

    Args:
        panel: ``player_id``, ``season``, ``rating`` (per-player-season ratings).
        ages: ``player_id``, ``season``, ``age``.
        smooth: Positive odd window for a centered moving average over observed ages.
            A window of one or a window wider than the series leaves the raw means intact.
            At the edges of a smoothed series, missing neighbors contribute zero.

    Returns:
        An ``AgingCurve`` mapping each integer starting age to its mean YoY delta.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nba.nba_darko import fit_aging_curve

            panel = pl.DataFrame({"player_id": [1, 1], "season": [2020, 2021], "rating": [10.0, 11.0]})
            ages = pl.DataFrame({"player_id": [1, 1], "season": [2020, 2021], "age": [24.0, 25.0]})
            curve = fit_aging_curve(panel, ages, smooth=1)
            print(curve.delta(24))  # ~1.0
    """
    if isinstance(smooth, bool) or not isinstance(smooth, (int, np.integer)) or smooth < 1 or smooth % 2 == 0:
        raise ValueError("smooth must be a positive odd integer")
    df = panel.join(ages, on=["player_id", "season"], how="inner", validate="m:1").sort(["player_id", "season"])
    # consecutive-season pairs per player
    nxt = df.with_columns(
        pl.col("season").shift(-1).over("player_id").alias("season_next"),
        pl.col("rating").shift(-1).over("player_id").alias("rating_next"),
    ).filter(pl.col("season_next") == pl.col("season") + 1)
    nxt = nxt.with_columns(
        (pl.col("rating_next") - pl.col("rating")).alias("delta"),
        pl.col("age").round(0).cast(pl.Int64).alias("age_int"),
    )
    grp = nxt.group_by("age_int").agg(pl.col("delta").mean().round(12).alias("mean_delta")).sort("age_int")
    ages_arr = grp["age_int"].to_list()
    deltas = np.array(grp["mean_delta"].to_list(), dtype=np.float64)
    if smooth > 1 and len(deltas) >= smooth:
        kern = np.ones(smooth) / smooth
        deltas = np.convolve(deltas, kern, mode="same")
    return AgingCurve(delta_by_age={int(a): float(d) for a, d in zip(ages_arr, deltas, strict=True)})


def _kalman_filter(
    ratings: np.ndarray,
    ages: np.ndarray,
    weights: np.ndarray,
    aging_curve: AgingCurve,
    q: float,
    obs_base: float,
    *,
    p0: float = 100.0,
) -> tuple[float, float, np.ndarray, np.ndarray]:
    """Run the per-player Kalman filter over an ordered season rating series.

    State: latent skill; drift = ``aging_curve.delta(age[t-1])``, process var ``q``;
    observation ``ratings[t]`` with variance ``obs_base / weights[t]``.

    Args:
        ratings: Ordered per-season ratings for one player (shape ``(n,)``).
        ages: Age at the start of each season (shape ``(n,)``).
        weights: Observation weight for each season (shape ``(n,)``); higher = more reliable.
        aging_curve: Fitted ``AgingCurve`` supplying per-age expected drift.
        q: Process (state transition) variance — controls how fast skill can drift.
        obs_base: Base observation variance; effective variance = ``obs_base / weights[t]``.
        p0: Initial state variance (default 100.0 — diffuse prior).

    Returns:
        ``(s_final, P_final, s_preds, innov_vars)`` — end-of-series filtered skill + variance,
        and the one-step-ahead predictions ``s_preds[t]`` (for t>=1) + their innovation
        variances ``innov_vars[t]`` (``P_pred + r_t``), used by the MLE fit + the validator.
        Indices 0 of ``s_preds`` and ``innov_vars`` are ``np.nan`` (no prediction for first obs).
    """
    n = len(ratings)
    s = float(ratings[0])
    P = float(p0)
    s_preds: np.ndarray = np.full(n, np.nan, dtype=np.float64)
    innov_vars: np.ndarray = np.full(n, np.nan, dtype=np.float64)
    for t in range(1, n):
        s_pred = s + aging_curve.delta(float(ages[t - 1]))
        P_pred = P + q
        r_t = obs_base / max(float(weights[t]), 1e-9)
        s_preds[t] = s_pred
        innov_vars[t] = P_pred + r_t
        k_gain = P_pred / (P_pred + r_t)
        s = s_pred + k_gain * (float(ratings[t]) - s_pred)
        P = (1.0 - k_gain) * P_pred
    return s, P, s_preds, innov_vars


def _shrunken_kalman_filter(
    ratings: np.ndarray,
    ages: np.ndarray,
    weights: np.ndarray,
    aging_curve: AgingCurve,
    q: float,
    obs_base: float,
    rating_penalty: float,
) -> tuple[float, float, np.ndarray, np.ndarray]:
    """:func:`_kalman_filter` for ratings a ridge fit has already pulled toward zero.

    A ridge rating is not skill plus noise that shrinks with playing time. It is about
    ``h * skill + noise`` with ``h = w / (w + rating_penalty)`` and noise variance
    ``obs_base * w / (w + rating_penalty) ** 2``: a player with few possessions has a rating near
    zero because the fit pulled it there, not because the skill was measured there. The ridge fit's
    own prior, mean 0 and variance ``obs_base / rating_penalty``, starts the filter, so after one
    season the filtered skill is that season's rating, and the first season is an observation like
    any other (index 0 of ``s_preds`` / ``innov_vars`` is filled).

    Args:
        ratings: Ordered per-season ridge ratings for one player (shape ``(n,)``).
        ages: Age at the start of each season (shape ``(n,)``).
        weights: Playing time behind each rating, in the units of ``rating_penalty``.
        aging_curve: Fitted ``AgingCurve`` supplying per-age expected drift.
        q: Process (state transition) variance.
        obs_base: Noise variance of one unit of weight.
        rating_penalty: Ridge penalty the ratings were fitted at.

    Returns:
        ``(s_final, P_final, s_preds, innov_vars)``; ``s_preds[t]`` predicts ``ratings[t]`` (the
        shrunken rating, not the skill).
    """
    n = len(ratings)
    s, P = 0.0, obs_base / rating_penalty
    s_preds: np.ndarray = np.empty(n, dtype=np.float64)
    innov_vars: np.ndarray = np.empty(n, dtype=np.float64)
    for t in range(n):
        if t:
            s += aging_curve.delta(float(ages[t - 1]))
            P += q
        w = max(float(weights[t]), 1e-9)
        h = w / (w + rating_penalty)
        v = h * h * P + obs_base * w / (w + rating_penalty) ** 2
        s_preds[t], innov_vars[t] = h * s, v
        k_gain = P * h / v
        s += k_gain * (float(ratings[t]) - h * s)
        P *= 1.0 - k_gain * h
    return s, P, s_preds, innov_vars


def _run_filter(
    ratings: np.ndarray,
    ages: np.ndarray,
    weights: np.ndarray,
    aging_curve: AgingCurve,
    q: float,
    obs_base: float,
    rating_penalty: float | None,
) -> tuple[float, float, np.ndarray, np.ndarray]:
    """The filter for raw ratings, or for ridge ratings when their ``rating_penalty`` is given."""
    if rating_penalty is None:
        return _kalman_filter(ratings, ages, weights, aging_curve, q, obs_base)
    return _shrunken_kalman_filter(ratings, ages, weights, aging_curve, q, obs_base, rating_penalty)


def _check_rating_penalty(panel: pl.DataFrame, rating_penalty: float | None) -> None:
    """Reject a penalty that is not a positive number, or a panel without the weights it needs."""
    if rating_penalty is None:
        return
    if not (math.isfinite(rating_penalty) and rating_penalty > 0):
        raise ValueError(f"rating_penalty must be a positive number, got {rating_penalty!r}")
    if "weight" not in panel.columns:
        raise ValueError("rating_penalty needs a 'weight' column: the playing time behind each rating")


def _forecast(
    s_final: float,
    P_final: float,
    age_last: float,
    aging_curve: AgingCurve,
    q: float,
) -> tuple[float, float]:
    """Forecast next season: skill + aging drift, SD = sqrt(P_final + q).

    Args:
        s_final: Filtered skill estimate at the end of the observed series.
        P_final: Filtered state variance at the end of the observed series.
        age_last: Player age at the last observed season.
        aging_curve: Fitted ``AgingCurve`` supplying per-age expected drift.
        q: Process variance — controls how fast skill can drift.

    Returns:
        ``(projected_rating, projected_sd)`` — one-season-ahead skill forecast and its
        standard deviation (``sqrt(P_final + q)``).
    """
    projected = s_final + aging_curve.delta(age_last)
    sd = float(np.sqrt(P_final + q))
    return float(projected), sd


def _player_series(
    panel: pl.DataFrame,
    ages: pl.DataFrame,
) -> Generator[tuple[int, np.ndarray, np.ndarray, np.ndarray, np.ndarray], None, None]:
    """Yield ``(player_id, seasons, ratings, ages, weights)`` per player, season-ordered."""
    w = "weight" if "weight" in panel.columns else None
    df = panel.join(ages, on=["player_id", "season"], how="inner").sort(["player_id", "season"])
    for (pid,), g in df.group_by("player_id", maintain_order=True):
        yield (
            int(pid),
            g["season"].to_numpy(),
            g["rating"].to_numpy().astype(np.float64),
            g["age"].to_numpy().astype(np.float64),
            (g[w].to_numpy().astype(np.float64) if w else np.ones(g.height)),
        )


def _neg_loglik(
    log_params: np.ndarray,
    series: list[tuple[int, np.ndarray, np.ndarray, np.ndarray, np.ndarray]],
    aging_curve: AgingCurve,
    rating_penalty: float | None = None,
) -> float:
    """Negative one-step-ahead Gaussian log-likelihood over all players (for MLE).

    With ``rating_penalty`` the first season counts too: the ridge prior predicts it, and without it
    nothing would tie ``obs_base`` to the spread of the ratings.
    """
    q = float(np.exp(log_params[0]))
    obs_base = float(np.exp(log_params[1]))
    ll = 0.0
    for _pid, _seasons, ratings, player_ages, weights in series:
        first = 1 if rating_penalty is None else 0
        if len(ratings) <= first:
            continue
        _s, _P, s_preds, innov_vars = _run_filter(
            ratings, player_ages, weights, aging_curve, q, obs_base, rating_penalty
        )
        for t in range(first, len(ratings)):
            v = innov_vars[t]
            resid = ratings[t] - s_preds[t]
            ll += -0.5 * (np.log(2.0 * np.pi * v) + resid * resid / v)
    return -ll


def _lag1_autocorr(
    series: list[tuple[int, np.ndarray, np.ndarray, np.ndarray, np.ndarray]],
) -> float:
    """Pooled raw lag-1 autocorrelation of ratings across all players.

    Uses raw (not per-player demeaned) pairs so the cross-sectional persistence signal
    (between-player skill variance) is included in the correlation.  High autocorr
    indicates strong persistent skill; near-zero indicates pure noise.
    """
    xs: list[float] = []
    ys: list[float] = []
    for _pid, _seasons, ratings, _ages, _weights in series:
        for t in range(len(ratings) - 1):
            xs.append(float(ratings[t]))
            ys.append(float(ratings[t + 1]))
    if len(xs) < 2:
        return 0.5
    x_arr, y_arr = np.array(xs), np.array(ys)
    sx, sy = float(np.std(x_arr)), float(np.std(y_arr))
    if sx < 1e-12 or sy < 1e-12:
        return 0.5
    return float(np.corrcoef(x_arr, y_arr)[0, 1])


def _shrunken_defaults(
    series: list[tuple[int, np.ndarray, np.ndarray, np.ndarray, np.ndarray]],
    rating_penalty: float,
) -> tuple[float, float]:
    """Starting ``(q, obs_base)`` for ridge ratings, on the scale of the panel's own weights.

    Under the ridge prior a rating's variance is ``(obs_base / rating_penalty) * w / (w + rating_penalty)``,
    which gives ``obs_base`` from the mean square. A 20th of the prior variance starts ``q``.
    """
    if not series:
        return 0.25, rating_penalty
    ratings = np.concatenate([s[2] for s in series])
    weights = np.maximum(np.concatenate([s[4] for s in series]), 1e-9)
    prior_var = float(np.sum(ratings**2) / np.sum(weights / (weights + rating_penalty)))
    if not (math.isfinite(prior_var) and prior_var > 0):
        prior_var = 1.0
    return prior_var / 20.0, prior_var * rating_penalty


def _fit_noise_params(
    panel: pl.DataFrame,
    ages: pl.DataFrame,
    aging_curve: AgingCurve,
    *,
    defaults: tuple[float, float] | None = None,
    rating_penalty: float | None = None,
    _rho_min: float = 0.05,
) -> tuple[float, float]:
    """MLE-fit ``(q, obs_base)`` by maximizing one-step-ahead forecast log-likelihood.

    A moment-based lower bound on ``q`` is applied after MLE to prevent the degenerate
    ``q → 0`` solution on low-persistence panels.  The bound uses the pooled raw lag-1
    autocorrelation ``ρ`` of the ratings: ``q_min = obs_base * (1 − ρ) / ρ`` (clamped to
    ``[_rho_min, 0.99]``).  On panels with strong cross-sectional skill persistence
    (``ρ ≈ 1``) the bound is near zero and the MLE value dominates.  On pure-noise panels
    (``ρ ≈ 0``) the bound is large, correctly reflecting that process noise ≈ observation
    noise when ratings carry no carry-forward information.

    **Model caveat (accept-with-doc):** The moment-based floor ``q_min = obs_base*(1-ρ)/ρ``
    assumes a local-level (random-walk-plus-noise) model and uses the ratings' pooled lag-1
    autocorrelation as a *heuristic* proxy for signal persistence — not the exact IMA(1,1)
    closed form — so it only ever *raises* a collapsed MLE ``q``, never lowers it.
    Additionally, ``rho_min=0.05`` caps the floor and can over-penalize (shrink toward
    carry-forward) a genuinely low-autocorrelation-but-skilled panel; this is acceptable for
    season-to-season NBA ratings where cross-sectional persistence ``ρ ≈ 0.9+`` is the norm.

    The floor also assumes that every observation has weight 1, so it is wrong by the size of the
    weights on a panel weighted by possessions. With ``rating_penalty`` there is no floor. The ridge
    prior ties ``obs_base`` to the spread of the ratings, and ``q`` may fit to about 0: then skill is
    read as unchanged between seasons apart from aging, a possession-weighted career rating. The
    search starts from :func:`_shrunken_defaults` instead of 1.0.

    Deterministic (no RNG). Numerical failures and unsuccessful or non-finite
    fits log the reason and use the defaults before applying the moment floor.
    Programming errors propagate. Diagnostics omit player data and exception text.

    Args:
        panel: ``player_id``, ``season``, ``rating`` (+ optional ``weight``) panel.
        ages: ``player_id``, ``season``, ``age``.
        aging_curve: Fitted ``AgingCurve`` supplying per-age expected drift.
        defaults: Start of the search, and the fallback ``(q, obs_base)`` when optimization fails or
            produces non-finite values. ``(0.25, 1.0)`` if None, or :func:`_shrunken_defaults` with
            ``rating_penalty``.
        rating_penalty: Ridge penalty the ratings were fitted at; None for ratings that are not shrunken.
        _rho_min: Internal floor on the lag-1 autocorrelation used for the ``q`` lower bound.

    Returns:
        ``(q, obs_base)`` — fitted process and base observation variance parameters.
    """
    series = list(_player_series(panel, ages))
    if defaults is None:
        defaults = (0.25, 1.0) if rating_penalty is None else _shrunken_defaults(series, rating_penalty)
    x0 = np.log(np.array(defaults, dtype=np.float64))
    q_mle, ob = defaults
    try:
        res = minimize(_neg_loglik, x0, args=(series, aging_curve, rating_penalty), method="Nelder-Mead")
    except (FloatingPointError, OverflowError, np.linalg.LinAlgError) as exc:
        _LOG.warning("DARKO using default noise parameters after %s", type(exc).__name__)
    else:
        if not res.success:
            _LOG.warning("DARKO using default noise parameters after optimizer non-convergence")
        elif not np.all(np.isfinite(res.x)):
            _LOG.warning("DARKO using default noise parameters after non-finite log estimate")
        else:
            with np.errstate(over="ignore"):
                q_estimate, obs_estimate = np.exp(res.x)
            if np.isfinite(q_estimate) and np.isfinite(obs_estimate):
                q_mle, ob = float(q_estimate), float(obs_estimate)
            else:
                _LOG.warning("DARKO using default noise parameters after non-finite variance")
    if rating_penalty is not None:
        return q_mle, ob
    # Moment-based lower bound: prevent q collapsing to zero on low-persistence panels.
    rho = _lag1_autocorr(series)
    rho_clamped = max(_rho_min, min(0.99, rho))
    q_min = ob * (1.0 - rho_clamped) / rho_clamped
    return max(q_mle, q_min), ob


@dataclass(frozen=True)
class ForecastResult:
    """Forecast-accuracy metrics: predicted-vs-actual next-season rating over held-out transitions."""

    forecast_rmse: float
    forecast_corr: float
    baseline_rmse: float
    n_forecasts: int


def darko_forecast_accuracy(
    panel: pl.DataFrame,
    ages: pl.DataFrame,
    *,
    aging_curve: AgingCurve | None = None,
    process_var: float | None = None,
    obs_base: float | None = None,
    rating_penalty: float | None = None,
    min_history: int = 1,
) -> ForecastResult:
    """Holdout forecast accuracy: for each transition, forecast N+1 from history <= N vs actual.

    For each player and each split at index ``t`` (prefix seasons ``0..t`` used to forecast
    season ``t+1``), run the Kalman filter on the prefix then forecast; the baseline is
    carry-forward (``ratings[t]``).  Global ``aging_curve`` and ``(q, obs_base)`` are fit on
    the full panel (low-dim parameters — standard practice; the holdout is on each player's
    rating-history prefix).

    Args:
        panel: ``player_id``, ``season``, ``rating`` (+ optional ``weight``) panel.
        ages: ``player_id``, ``season``, ``age``.
        aging_curve: Fitted ``AgingCurve``; fit from ``panel`` if None.
        process_var: Kalman process variance ``q``; MLE-fit from ``panel`` if None.
        obs_base: Kalman base observation variance; MLE-fit from ``panel`` if None.
        rating_penalty: Ridge penalty behind the ratings, as in :func:`nba_darko`. The forecast is
            then of skill, while the rating it is compared with is still shrunken.
        min_history: Minimum prefix length before a forecast is scored (default 1).

    Returns:
        ``ForecastResult`` with ``forecast_rmse`` / ``forecast_corr`` vs the actual next-season
        rating, ``baseline_rmse`` = carry-forward RMSE, and ``n_forecasts`` (total held-out
        transitions across all players).

    Example:
        Quick start — evaluate projection quality on a rating panel::

            from sportsdataverse.nba.nba_darko import darko_forecast_accuracy
            res = darko_forecast_accuracy(rating_panel, ages_panel)
            print(res.forecast_rmse, res.baseline_rmse, res.forecast_corr)

        Pass pre-fitted params to skip the global MLE step::

            from sportsdataverse.nba.nba_darko import fit_aging_curve, _fit_noise_params
            curve = fit_aging_curve(panel, ages)
            q, ob = _fit_noise_params(panel, ages, curve)
            res = darko_forecast_accuracy(panel, ages, aging_curve=curve, process_var=q, obs_base=ob)

        See Also:
            * `nba_darko`_ -- one-shot next-season projection for all players
            * `hoopR`_ -- Men's basketball R package

        .. _nba_darko: sportsdataverse.nba.nba_darko.nba_darko
        .. _hoopR: https://hoopR.sportsdataverse.org
    """
    _check_rating_penalty(panel, rating_penalty)
    curve = aging_curve if aging_curve is not None else fit_aging_curve(panel, ages)
    if process_var is None or obs_base is None:
        q_fit, o_fit = _fit_noise_params(panel, ages, curve, rating_penalty=rating_penalty)
        q = process_var if process_var is not None else q_fit
        ob = obs_base if obs_base is not None else o_fit
    else:
        q, ob = process_var, obs_base

    preds: list[float] = []
    actuals: list[float] = []
    base: list[float] = []
    for _pid, _seasons, ratings, ages_seq, weights in _player_series(panel, ages):
        for t in range(min_history, len(ratings) - 1):
            s_f, P_f, _sp, _iv = _run_filter(
                ratings[: t + 1], ages_seq[: t + 1], weights[: t + 1], curve, q, ob, rating_penalty
            )
            proj, _sd = _forecast(s_f, P_f, float(ages_seq[t]), curve, q)
            preds.append(proj)
            actuals.append(float(ratings[t + 1]))
            base.append(float(ratings[t]))

    if not preds:
        return ForecastResult(float("nan"), float("nan"), float("nan"), 0)

    p, a, b = np.array(preds), np.array(actuals), np.array(base)
    rmse = float(np.sqrt(np.mean((p - a) ** 2)))
    base_rmse = float(np.sqrt(np.mean((b - a) ** 2)))
    corr = float(np.corrcoef(p, a)[0, 1]) if p.size > 1 and np.std(p) > 0 else 0.0
    return ForecastResult(rmse, corr, base_rmse, int(p.size))


def nba_darko(
    panel: pl.DataFrame,
    ages: pl.DataFrame,
    *,
    aging_curve: AgingCurve | None = None,
    process_var: float | None = None,
    obs_base: float | None = None,
    rating_penalty: float | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Project each player's next-season rating via a per-player Kalman filter + aging curve.

    Args:
        panel: ``player_id, season, rating`` (+ optional ``weight``) — a multi-season rating panel.
        ages: ``player_id, season, age`` (from ``nba_player_ages``).
        aging_curve: an ``AgingCurve``; fitted from ``panel`` if None.
        process_var: Kalman process variance ``q``; MLE-fit from ``panel`` if None.
        obs_base: Kalman base observation variance; MLE-fit from ``panel`` if None.
        rating_penalty: ridge penalty the ratings were fitted at, in the units of ``weight``; None
            (the default) reads a rating as skill plus noise of variance ``obs_base / weight``. Ridge
            ratings such as plain RAPM need it: they are already shrunken by playing time, so without
            it a possession-weighted panel comes back almost unchanged, each player's last season
            repeated. ``RAPM_PENALTY`` is per possession on one end, so with
            ``weight = off_poss + def_poss`` pass ``2 * RAPM_PENALTY[league_id]``.
        return_as_pandas: return pandas instead of polars.

    Returns:
        ``player_id, last_season, forecast_season, filtered_skill, projected_rating, projected_sd``.

    Raises:
        ValueError: If ``rating_penalty`` is not a positive number, or is given for a panel with no
            ``weight`` column.

    Example:
        Project next season from a multi-season adj-RAPM panel::

            from sportsdataverse.nba import nba_darko, nba_player_ages
            proj = nba_darko(rating_panel, ages_panel)
            print(proj.sort("projected_rating", descending=True).head())

        Plain RAPM weighted by possessions: say what penalty it was fitted at::

            from sportsdataverse.nba.nba_rapm import RAPM_PENALTY
            proj = nba_darko(rapm_panel, ages_panel, rating_penalty=2 * RAPM_PENALTY["00"])
    """
    _check_rating_penalty(panel, rating_penalty)
    curve = aging_curve if aging_curve is not None else fit_aging_curve(panel, ages)
    if process_var is None or obs_base is None:
        q_fit, o_fit = _fit_noise_params(panel, ages, curve, rating_penalty=rating_penalty)
        q = process_var if process_var is not None else q_fit
        ob = obs_base if obs_base is not None else o_fit
    else:
        q = process_var
        ob = obs_base
    rows: list[dict[str, object]] = []
    for pid, seasons, ratings, ages_seq, weights in _player_series(panel, ages):
        s_final, P_final, _sp, _iv = _run_filter(ratings, ages_seq, weights, curve, q, ob, rating_penalty)
        proj, sd = _forecast(s_final, P_final, float(ages_seq[-1]), curve, q)
        last_season = int(seasons[-1])
        rows.append(
            {
                "player_id": pid,
                "last_season": last_season,
                "forecast_season": last_season + 1,
                "filtered_skill": float(s_final),
                "projected_rating": proj,
                "projected_sd": sd,
            }
        )
    out = pl.DataFrame(
        rows,
        schema={
            "player_id": pl.Int64,
            "last_season": pl.Int64,
            "forecast_season": pl.Int64,
            "filtered_skill": pl.Float64,
            "projected_rating": pl.Float64,
            "projected_sd": pl.Float64,
        },
    )
    return out.to_pandas() if return_as_pandas else out
