"""Linear mixed models with crossed varying intercepts, fit by REML (lme4's ``lmer`` for ``(1 | g)`` terms).

The model is ``y = X beta + sum_k Z_k b_k + e`` with ``b_k ~ N(0, sigma_k^2 I)`` for each grouping factor
``k`` and ``e ~ N(0, sigma^2 I)``. It is the model ``lme4::lmer(y ~ x + (1 | g1) + (1 | g2), REML = TRUE)``
fits, and the fit follows lme4's formulation (Bates, Maechler, Bolker and Walker 2015, "Fitting Linear
Mixed-Effects Models Using lme4", JSS 67(1), section 3): the relative covariance factor
``Lambda = diag(theta_k)`` (``theta_k = sigma_k / sigma``), the Cholesky factor ``L`` of
``Lambda' Z' Z Lambda + I``, and the profiled REML criterion

    d_R(theta) = log|L|^2 + log|R_X|^2 + (n - p) * (1 + log(2 pi r^2 / (n - p)))

minimized over ``theta >= 0``. ``r^2`` is the penalized residual sum of squares. Every quantity is built
from the cross products ``Z'Z``, ``Z'X``, ``X'X``, ``Z'y``, ``X'y`` and ``y'y``, so one evaluation costs
``O(q^3)`` in the ``q`` random-effect levels and nothing in the ``n`` rows. ``Z'Z`` is held dense: the
football WAR models have under ~1,500 levels per fit.

Rank-deficient fixed-effect columns are dropped as lme4 does (left to right, keeping the earlier of
two collinear columns), and their coefficients are reported as ``nan``. The search runs on one BLAS
thread: the factorizations are small, and a multithreaded OpenBLAS made them some 20 times slower.

Used by :func:`sportsdataverse.nfl.nfl_player_war`; football-agnostic so a college port can share it.
"""

from __future__ import annotations

import threading
from collections.abc import Callable, Sequence
from dataclasses import dataclass

import numpy as np
from scipy.linalg import cho_factor, solve_triangular
from scipy.optimize import minimize
from scipy.sparse import csc_matrix
from threadpoolctl import threadpool_limits

__all__ = ["VaryingInterceptFit", "fit_varying_intercepts"]

# threadpool_limits sets process-wide BLAS limits; overlapping fits in threads would restore each other's out of
# order. ponytail: one global lock, so threaded fits run one at a time (processes are unaffected).
_BLAS_LOCK = threading.Lock()

#: Relative tolerance for dropping a rank-deficient fixed-effect column (lme4's ``tolerance`` in
#: ``chkRank.drop.cols`` is 1e-7).
RANK_TOLERANCE: float = 1e-7

#: A relative SD below the first value counts as on the zero boundary; the search restarts it at the larger
#: of the second value and the largest fitted relative SD, and keeps the restart if its criterion is lower.
BOUNDARY_ESCAPE: tuple[float, float] = (1e-6, 0.1)

#: Finite-difference step for the coarse gradient search on the relative SDs. scipy's default (1e-8)
#: drowns in the criterion's rounding noise and stalls on the zero boundary; 1e-6 found lme4's optimum
#: for all four nflWAR 2017 models (``tests/nfl/test_nfl_player_war.py``).
FD_STEP: float = 1e-6


@dataclass(frozen=True)
class VaryingInterceptFit:
    """A fitted crossed varying-intercept model.

    Attributes:
        beta: Fixed-effect coefficients ``(p,)`` in the column order of ``X`` (``nan`` for a dropped
            rank-deficient column).
        effects: One array per grouping factor, in the order passed: the conditional mode (BLUP) of each
            level's intercept, ``b = Lambda u`` with ``u`` the penalized least-squares solution (on the
            response scale), as ``lme4::ranef`` reports it.
        sd: Standard deviation of each grouping factor's intercepts, ``sigma * theta_k``.
        sigma: Residual standard deviation.
        theta: The fitted relative standard deviations ``sigma_k / sigma``.
        reml: The REML criterion at the optimum (``lme4::REMLcrit``).
        n_obs: Rows fit.
        converged: Whether the optimizer run behind the kept optimum reported convergence.
    """

    beta: np.ndarray
    effects: tuple[np.ndarray, ...]
    sd: tuple[float, ...]
    sigma: float
    theta: tuple[float, ...]
    reml: float
    n_obs: int
    converged: bool


def _keep_columns(X: np.ndarray) -> np.ndarray:
    """Indices of a full-rank subset of ``X``'s columns: left to right, a column is dropped when it lies in
    the span of the ones kept before it (R's ``qr`` / lme4's ``chkRank.drop.cols`` keep the earlier column)."""
    keep: list[int] = []
    for j in range(X.shape[1]):
        col = X[:, j]
        norm = np.linalg.norm(col)
        if norm == 0:
            continue
        resid = col - X[:, keep] @ np.linalg.lstsq(X[:, keep], col, rcond=None)[0] if keep else col
        if np.linalg.norm(resid) > RANK_TOLERANCE * norm:
            keep.append(j)
    return np.array(keep, dtype=np.int64)


def _checked(
    y: np.ndarray, X: np.ndarray, groups: Sequence[np.ndarray]
) -> tuple[np.ndarray, np.ndarray, list[np.ndarray], list[int], np.ndarray, int]:
    """Validated float arrays, integer codes, level counts, the identifiable X columns and the REML dof."""
    y = np.asarray(y, dtype=np.float64)
    X = np.asarray(X, dtype=np.float64)
    if y.ndim != 1 or X.ndim != 2:
        raise ValueError(f"y must be 1-D and X 2-D, got {y.ndim}-D and {X.ndim}-D")
    n = y.shape[0]
    if n == 0 or X.shape[0] != n:
        raise ValueError(f"y has {n} rows and X has {X.shape[0]}; both must be equal and non-zero")
    codes = [np.asarray(g, dtype=np.int64) for g in groups]
    sizes = []
    for k, g in enumerate(codes):
        if g.ndim != 1 or g.shape[0] != n:
            raise ValueError(f"grouping factor {k} has shape {g.shape}, expected ({n},)")
        size = int(g.max()) + 1
        # a code outside 0..n-1 leaves a level empty; reject it before bincount allocates that many bins
        if g.min() < 0 or size > n or np.bincount(g, minlength=size).min() == 0:
            raise ValueError(f"grouping factor {k} has a level with no rows")
        sizes.append(size)
    if not codes:
        raise ValueError("at least one grouping factor is required")
    keep = _keep_columns(X)
    p = len(keep)
    if n - p <= 0:
        raise ValueError(f"{n} rows for {p} fixed-effect columns; REML needs more rows than columns")
    return y, X, codes, sizes, keep, n - p


@dataclass(frozen=True)
class _Normal:
    """The cross products one REML criterion evaluation needs."""

    ZtZ: np.ndarray
    ZtX: np.ndarray
    Zty: np.ndarray
    XtX: np.ndarray
    Xty: np.ndarray
    yty: float
    eye: np.ndarray
    factor_of_level: np.ndarray
    dof: int
    y: np.ndarray
    Xk: np.ndarray
    Z: csc_matrix


def _normal_equations(
    y: np.ndarray, Xk: np.ndarray, codes: list[np.ndarray], sizes: list[int], dof: int
) -> tuple[_Normal, np.ndarray]:
    """Cross products of the sparse random-effects design with itself, ``Xk`` and ``y``, and the level offsets."""
    n, n_factors = y.shape[0], len(codes)
    offsets = np.concatenate([[0], np.cumsum(sizes)])
    q = int(offsets[-1])
    rows = np.tile(np.arange(n), n_factors)
    cols = np.concatenate([g + offsets[k] for k, g in enumerate(codes)])
    Z = csc_matrix((np.ones(n * n_factors), (rows, cols)), shape=(n, q))
    ZtZ = (Z.T @ Z).toarray()
    ZtX = np.asarray(Z.T @ Xk)
    Zty = np.asarray(Z.T @ y).ravel()
    XtX = Xk.T @ Xk
    Xty = Xk.T @ y
    yty = float(y @ y)
    eye = np.eye(q)
    factor_of_level: np.ndarray = np.repeat(np.arange(n_factors), sizes)

    return _Normal(ZtZ, ZtX, Zty, XtX, Xty, yty, eye, factor_of_level, dof, y, Xk, Z), offsets


def _solve(theta: np.ndarray, m: _Normal) -> tuple[float, np.ndarray, np.ndarray, float]:
    """REML criterion, fixed effects, BLUPs and residual sum of squares at ``theta`` (lme4's PLS step)."""
    lam = theta[m.factor_of_level]
    A = lam[:, None] * m.ZtZ * lam[None, :] + m.eye
    L, _ = cho_factor(A, lower=True, check_finite=False)
    L = np.tril(L)
    RZX = solve_triangular(L, lam[:, None] * m.ZtX, lower=True, check_finite=False)
    cu = solve_triangular(L, lam * m.Zty, lower=True, check_finite=False)
    RX, _ = cho_factor(m.XtX - RZX.T @ RZX, lower=False, check_finite=False)
    RX = np.triu(RX)
    cb = solve_triangular(RX, m.Xty - RZX.T @ cu, trans="T", lower=False, check_finite=False)
    beta = solve_triangular(RX, cb, lower=False, check_finite=False)
    u = solve_triangular(L, cu - RZX @ beta, trans="T", lower=True, check_finite=False)
    r2 = m.yty - float(cu @ cu) - float(cb @ cb)
    if r2 <= 1e-8 * m.yty:  # the subtraction cancelled (a large mean, a near-exact fit): use the residuals
        resid = m.y - m.Xk @ beta - m.Z @ (lam * u)
        r2 = float(resid @ resid + u @ u)
    r2 = max(r2, float(np.finfo(float).tiny))
    dev = (
        2.0 * float(np.sum(np.log(np.diag(L))))
        + 2.0 * float(np.sum(np.log(np.diag(RX))))
        + m.dof * (1.0 + np.log(2.0 * np.pi * r2 / m.dof))
    )
    return dev, beta, lam * u, r2


def _escape_boundary(
    run: Callable[[np.ndarray], tuple[np.ndarray, float, bool]], theta: np.ndarray, best: float, converged: bool
) -> tuple[np.ndarray, float, bool]:
    """Restart each theta_k stuck at 0 off the boundary; keep any lower criterion.

    A search can settle on a theta_k = 0 face that is not the optimum (lme4's BOBYQA can too, but its trust
    region usually walks off it)."""
    for _ in range(theta.shape[0]):
        improved = False
        for k in map(int, np.flatnonzero(theta < BOUNDARY_ESCAPE[0])):
            x0 = theta.copy()
            x0[k] = max(BOUNDARY_ESCAPE[1], float(theta.max()))
            cand, value, ok = run(x0)
            if value < best - 1e-9:
                theta, best, converged, improved = cand, value, ok, True
        if not improved:
            break
    return theta, best, converged


def fit_varying_intercepts(
    y: np.ndarray,
    X: np.ndarray,
    groups: Sequence[np.ndarray],
    *,
    theta0: Sequence[float] | None = None,
) -> VaryingInterceptFit:
    """Fit ``y ~ X + (1 | g_1) + ... + (1 | g_K)`` by REML.

    Args:
        y (np.ndarray): Response ``(n,)``.
        X (np.ndarray): Fixed-effect design ``(n, p)``, including the intercept column.
        groups (Sequence[np.ndarray]): One integer code array ``(n,)`` per grouping factor, coded
            ``0 .. n_levels - 1``; every code in that range must occur (a level with no rows is not
            identifiable).
        theta0 (Sequence[float] | None): Starting relative standard deviations; lme4's default is 1 for
            each factor.

    Returns:
        VaryingInterceptFit: The fit.

    Raises:
        ValueError: If shapes disagree, a factor has an empty level, there are no rows, or there are no
            more rows than fixed-effect columns.

    Example:
        Players nested in nothing, one intercept each::

            import numpy as np
            from sportsdataverse.football.varying_intercepts import fit_varying_intercepts

            rng = np.random.default_rng(0)
            player = rng.integers(0, 50, 2000)
            y = rng.normal(0, 0.3, 50)[player] + rng.normal(size=2000)
            fit = fit_varying_intercepts(y, np.ones((2000, 1)), [player])
            fit.sd, fit.effects[0][:5]

    See Also:
        * :func:`sportsdataverse.nfl.nfl_player_war` -- the nflWAR port built on it
        * `lme4 <https://cran.r-project.org/package=lme4>`_ -- the R package whose fit this reproduces
    """
    y, X, codes, sizes, keep, dof = _checked(y, X, groups)
    n, n_factors = y.shape[0], len(codes)
    Xk = X[:, keep]
    m, offsets = _normal_equations(y, Xk, codes, sizes, dof)

    def _criterion(theta: np.ndarray) -> float:
        try:
            return _solve(theta, m)[0]
        except np.linalg.LinAlgError:
            return np.inf

    bounds = [(0.0, None)] * n_factors

    def _run(x0: np.ndarray) -> tuple[np.ndarray, float, bool]:
        # The criterion carries rounding noise of ~1e-10 relative, so a finite-difference gradient is only
        # good for finding the basin (a step of FD_STEP); a derivative-free polish then settles the optimum.
        coarse = minimize(
            _criterion, x0, method="L-BFGS-B", bounds=bounds, options={"eps": FD_STEP, "ftol": 1e-13, "gtol": 1e-9}
        )
        fine = minimize(
            _criterion,
            np.clip(coarse.x, 0.0, None),
            method="Nelder-Mead",
            bounds=bounds,
            options={"xatol": 1e-9, "fatol": 1e-10, "maxiter": 1000 * n_factors},
        )
        res = fine if fine.fun <= coarse.fun else coarse
        return np.clip(res.x, 0.0, None), float(res.fun), bool(res.success)

    start = np.ones(n_factors) if theta0 is None else np.asarray(theta0, dtype=np.float64)
    with _BLAS_LOCK, threadpool_limits(limits=1):
        theta, _, converged = _escape_boundary(_run, *_run(start))
        dev, beta_k, blups, r2 = _solve(theta, m)
    sigma = float(np.sqrt(r2 / dof))
    beta = np.full(X.shape[1], np.nan)
    beta[keep] = beta_k
    effects = tuple(blups[offsets[k] : offsets[k + 1]] for k in range(n_factors))
    return VaryingInterceptFit(
        beta=beta,
        effects=effects,
        sd=tuple(float(sigma * t) for t in theta),
        sigma=sigma,
        theta=tuple(float(t) for t in theta),
        reml=float(dev),
        n_obs=n,
        converged=converged,
    )
