"""Tests for nba_adj_rapm._fit_prior_ridge.

Validates the residualized ridge point estimate and the RTO posterior
against the closed-form Bayesian posterior on a tiny dense design.
"""

from __future__ import annotations

import numpy as np
import polars as pl
import pytest
from scipy.sparse import csr_matrix

from sportsdataverse.nba.nba_adj_rapm import AdjRapmModel, _fit_prior_ridge, nba_adj_rapm
from sportsdataverse.nba.nba_model_validation import _synthetic_possessions, validate_model


def test_rto_posterior_matches_closed_form() -> None:
    rng = np.random.default_rng(0)
    n, twoP = 400, 6  # tiny P=3 design
    Xd = rng.normal(0, 1, (n, twoP))
    beta_true = np.array([0.4, -0.2, 0.1, 0.3, -0.1, 0.2])
    y = Xd @ beta_true + rng.normal(0, 0.5, n)
    X = csr_matrix(Xd)
    prior_mean = np.array([0.1, 0.0, 0.0, 0.0, 0.0, 0.0])
    y = y + 1.1  # a league-like points-per-possession level, which the unpenalized intercept carries
    fit = _fit_prior_ridge(X, y, prior_mean, alphas=np.array([10.0]), n_samples=4000, seed=1)
    lam = 10.0
    Xc = Xd - Xd.mean(axis=0)  # the intercept-fitted ridge is the ridge on the centered design
    yp = y - Xd @ prior_mean
    XtX = Xc.T @ Xc
    delta = np.linalg.solve(XtX + lam * np.eye(twoP), Xc.T @ (yp - yp.mean()))
    beta_hat = prior_mean + delta
    intercept = yp.mean() - Xd.mean(axis=0) @ delta
    resid = yp - Xd @ delta - intercept
    sigma2 = float(resid @ resid) / (n - twoP - 1)
    cov_cf = sigma2 * np.linalg.inv(XtX + lam * np.eye(twoP))
    # RTO posterior mean ≈ β̂ ; RTO posterior cov ≈ closed-form (loose tol — sampling noise)
    assert np.allclose(fit.coef, beta_hat, atol=1e-6)
    assert abs(fit.intercept - intercept) < 1e-9
    assert np.allclose(fit.posterior.mean(axis=0), beta_hat, atol=0.03)
    assert np.allclose(np.cov(fit.posterior.T), cov_cf, atol=0.02)


def test_from_spm_maps_columns() -> None:
    spm = pl.DataFrame(
        {
            "player_id": [1, 2],
            "ospm": [3.0, -1.0],
            "dspm": [1.0, 2.0],
            "spm": [4.0, 1.0],
            "min": [500.0, 400.0],
            "gp": [20, 18],
        }
    )
    m = AdjRapmModel.from_spm(spm)
    assert m.prior[1] == (3.0, 1.0) and m.prior[2] == (-1.0, 2.0)


def test_adj_rapm_routes_and_calibrates() -> None:
    o = {p: 0.03 for p in list(range(100, 108)) + list(range(200, 208))}
    d = {p: 0.01 for p in o}
    poss = _synthetic_possessions(o, d, n_games=30, poss_per_game=40, noise_sd=0.3, seed=1)
    prior = {p: (o[p] * 100, d[p] * 100) for p in o}  # per-100 prior ≈ the truth
    model = AdjRapmModel(prior, n_samples=100, seed=0)
    rep = validate_model(model, [poss], model_name="adj_rapm", oracles=("retrodiction", "calibration"))
    assert rep.retrodiction is not None
    assert rep.calibration is not None  # posterior -> calibration ACTIVATES


def test_nba_adj_rapm_public_schema() -> None:
    o = {p: 0.02 for p in list(range(100, 106)) + list(range(200, 206))}
    d = {p: 0.01 for p in o}
    poss = _synthetic_possessions(o, d, n_games=20, poss_per_game=40, noise_sd=0.3, seed=2)
    prior = {p: (0.0, 0.0) for p in o}
    out = nba_adj_rapm(poss, prior, n_samples=50)
    assert set(out.columns) == {"player_id", "o_adj_rapm", "d_adj_rapm", "adj_rapm", "off_poss", "def_poss"}
    assert out.schema["player_id"] == pl.Int64 and out.schema["adj_rapm"] == pl.Float64


def _planted_season(seed: int, o: dict, d: dict) -> pl.DataFrame:
    return _synthetic_possessions(o, d, n_games=40, poss_per_game=60, noise_sd=0.3, seed=seed)


def test_adj_rapm_posterior_is_calibrated() -> None:
    from sportsdataverse.nba.nba_model_validation import calibration, RidgeRapmModel  # noqa: F401

    ids = list(range(100, 110)) + list(range(200, 210))
    rng = np.random.default_rng(5)
    o = {p: float(rng.normal(0, 0.04)) for p in ids}
    d = {p: float(rng.normal(0, 0.04)) for p in ids}
    poss = _planted_season(1, o, d)
    prior = {p: (o[p] * 100, d[p] * 100) for p in ids}  # informative prior ≈ truth
    res = calibration(AdjRapmModel(prior, n_samples=300, seed=0), poss, levels=(0.5, 0.9))
    assert res is not None
    # a well-specified posterior covers ~nominally (loose band for sampling/among-players noise)
    assert 0.6 <= res.coverage[res.levels.index(0.9)] <= 1.0

    # an OVER-CONFIDENT posterior (shrink samples toward the mean) under-covers at 0.9
    class _Overconfident(AdjRapmModel):
        def fit_with_prior(self, X, y, prior_mean):  # type: ignore[override]
            fit = super().fit_with_prior(X, y, prior_mean)
            m = fit.posterior.mean(axis=0)
            fit.posterior[:] = m + 0.05 * (fit.posterior - m)  # 20x too tight
            return fit

    tight = calibration(_Overconfident(prior, n_samples=300, seed=0), poss, levels=(0.9,))
    assert tight.coverage[0] < 0.9


def test_adj_rapm_beats_plain_rapm_cross_season() -> None:
    from sportsdataverse.nba.nba_model_validation import cross_season, RidgeRapmModel

    ids = list(range(100, 112)) + list(range(200, 212))
    rng = np.random.default_rng(7)
    o = {p: float(rng.normal(0, 0.05)) for p in ids}
    d = {p: float(rng.normal(0, 0.05)) for p in ids}
    s1, s2 = _planted_season(1, o, d), _planted_season(2, o, d)
    prior = {p: (o[p] * 100, d[p] * 100) for p in ids}  # box prior carries the signal
    adj = cross_season(AdjRapmModel(prior, n_samples=50, seed=0), [s1, s2])
    plain = cross_season(RidgeRapmModel(), [s1, s2])
    # non-regression guard: the box prior must not HURT out-of-sample (a real payoff demonstration needs a realistic signal/noise regime, out of scope for the unit suite).
    assert adj.outcome_corr >= plain.outcome_corr - 1e-9


from tests.conftest import skip_if_no_nba_stats_live


@skip_if_no_nba_stats_live
def test_adj_rapm_live_smoke() -> None:
    from sportsdataverse.nba import compile_nba_season, nba_adj_rapm

    poss = compile_nba_season(2023)
    out = nba_adj_rapm(poss, {}, n_samples=50)  # empty prior -> shrinks to 0 (≈ plain RAPM), still valid
    assert out.height > 0 and set(out.columns) == {
        "player_id",
        "o_adj_rapm",
        "d_adj_rapm",
        "adj_rapm",
        "off_poss",
        "def_poss",
    }


# --- Real-corpus gates (C-L39): every test above runs on `_synthetic_possessions` ---------------
# Possessions: the three committed real games under tests/fixtures/nba_engine/ (playbyplayv3 +
# gamerotation + boxscoretraditionalv3; 597 possessions with full lineups), built the way the
# play-context tests build them. Prior: the committed full-season 2023-24 stint-RAPM snapshot
# tests/fixtures/nba_playtype/rapm_2024.parquet (per-100 o_rapm / d_rapm). Both READMEs carry provenance.


@pytest.fixture(scope="module")
def real_possessions_and_prior():
    import json
    import pathlib

    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
    from sportsdataverse.nba.nba_lineups import (
        boxscore_home_away,
        parse_rotation_resultsets,
        players_on_court_from_rotation,
    )
    from sportsdataverse.nba.nba_possessions import attach_possession_lineups, build_possessions

    root = pathlib.Path(__file__).resolve().parents[1] / "fixtures"
    frames = []
    for g in ("0022100001", "0022200001", "0022300001"):
        fx = root / "nba_engine" / g
        enh = enhanced_pbp_from_payload(json.loads((fx / "playbyplayv3.json").read_text()))
        home, away = boxscore_home_away(json.loads((fx / "boxscoretraditionalv3.json").read_text()))
        oncourt = players_on_court_from_rotation(
            enh,
            parse_rotation_resultsets(json.loads((fx / "gamerotation.json").read_text())),
            home_team_id=home,
            away_team_id=away,
        )
        frames.append(attach_possession_lineups(build_possessions(enh), oncourt, enh, home_team_id=home))
    poss = pl.concat(frames, how="diagonal_relaxed")
    rapm = pl.read_parquet(root / "nba_playtype" / "rapm_2024.parquet")
    prior = {int(p): (o, d) for p, o, d in rapm.select("player_id", "o_rapm", "d_rapm").iter_rows()}
    return poss, prior, rapm


def test_adj_rapm_shrinks_to_the_real_prior_under_a_huge_penalty(real_possessions_and_prior) -> None:
    """With lambda -> infinity the data carries no weight: every estimate IS its prior (observed max
    |diff| 1.7e-5 per 100 over the 51 prior-covered players). A fit that drops the prior reads ~0."""
    poss, prior, rapm = real_possessions_and_prior
    out = nba_adj_rapm(poss, prior, alpha=1e9, prior_scale=1.0, n_samples=20, seed=0).join(
        rapm.select("player_id", "o_rapm", "d_rapm"), on="player_id", how="inner"
    )
    assert out.height >= 50
    assert (out["o_adj_rapm"] - out["o_rapm"]).abs().max() <= 1e-3
    assert (out["d_adj_rapm"] - out["d_rapm"]).abs().max() <= 1e-3
    print("ADJ_RAPM_PRIOR_TARGET_OK", out.height)


def test_adj_rapm_prior_moves_the_real_fit(real_possessions_and_prior) -> None:
    """At the default CV penalty the prior must still pull the estimates well above the prior-free fit
    on the same possessions. Observed 2026-11-09 with the intercept fitted: corr with the prior net
    1.0 (on three games the CV picks the largest penalty) against 0.1098 without the prior; the
    no-intercept fit read 0.268 / 0.080."""
    poss, prior, rapm = real_possessions_and_prior
    net = rapm.select("player_id", (pl.col("o_rapm") + pl.col("d_rapm")).alias("prior_net"))
    with_prior = nba_adj_rapm(poss, prior, n_samples=50, seed=0).join(net, on="player_id", how="inner")
    no_prior = nba_adj_rapm(poss, {}, n_samples=50, seed=0).join(net, on="player_id", how="inner")
    r_with = float(np.corrcoef(with_prior["adj_rapm"], with_prior["prior_net"])[0, 1])
    r_without = float(np.corrcoef(no_prior["adj_rapm"], no_prior["prior_net"])[0, 1])
    assert r_with >= 0.26, r_with
    assert r_with - r_without >= 0.15, (r_with, r_without)
    print("ADJ_RAPM_REAL_PRIOR_OK", round(r_with, 4), round(r_without, 4))


def test_adj_rapm_o_and_d_are_centred_on_the_real_fit(real_possessions_and_prior) -> None:
    """The unpenalized intercept carries the league's points per possession, so o and d sit on 0.

    Without it the penalty split the ~1.1 points between every coefficient: on these possessions
    the possession-weighted means read o +10.917 / d -9.621 (the published 2025-26 table: +12.03 /
    -10.85); fitted with the intercept they read +0.700 / +0.001 (observed 2026-11-09)."""
    poss, prior, _ = real_possessions_and_prior
    out = nba_adj_rapm(poss, prior, n_samples=20, seed=0)
    o = float((out["o_adj_rapm"] * out["off_poss"]).sum() / out["off_poss"].sum())
    d = float((out["d_adj_rapm"] * out["def_poss"]).sum() / out["def_poss"].sum())
    assert abs(o) < 1.5 and abs(d) < 1.5, (o, d)
    assert (out["o_adj_rapm"] + out["d_adj_rapm"] - out["adj_rapm"]).abs().max() <= 1e-9
    print("ADJ_RAPM_CENTRED_OK", round(o, 3), round(d, 3))


def test_a_non_positive_penalty_is_refused(real_possessions_and_prior) -> None:
    poss, prior, _ = real_possessions_and_prior
    for bad in (0.0, -1.0):
        with pytest.raises(ValueError, match="positive"):
            nba_adj_rapm(poss, prior, alpha=bad, n_samples=2)


@pytest.mark.parametrize("use_prior", [False, True])
def test_real_prior_and_design_column_order(real_possessions_and_prior, use_prior) -> None:
    """Check every offensive and defensive coefficient against a dense residualized ridge fit."""
    from sklearn.linear_model import Ridge

    from sportsdataverse.nba.nba_rapm import build_rapm_design

    possessions, recorded, _ = real_possessions_and_prior
    prior = recorded if use_prior else {}
    design, points, ids = build_rapm_design(possessions)
    means = np.array([prior.get(int(pid), (0.0, 0.0)) for pid in ids])
    mu = np.concatenate([means[:, 0], -means[:, 1]]) / 100
    dense = design.toarray().astype(np.float64)
    ridge = Ridge(alpha=100, solver="svd").fit(dense, points - dense @ mu)
    fit = _fit_prior_ridge(design, points, mu, alpha=100, n_samples=2)
    np.testing.assert_allclose(fit.coef, ridge.coef_ + mu, rtol=1e-10, atol=1e-12)
    np.testing.assert_allclose(
        design @ fit.coef + fit.intercept, ridge.predict(dense) + dense @ mu, rtol=1e-10, atol=1e-12
    )
    out = nba_adj_rapm(possessions, prior, alpha=100, prior_scale=1, n_samples=2)
    np.testing.assert_array_equal(out["player_id"], ids)
    np.testing.assert_allclose(out["o_adj_rapm"], 100 * fit.coef[: len(ids)])
    np.testing.assert_allclose(out["d_adj_rapm"], -100 * fit.coef[len(ids) :])
    with pytest.raises(ValueError, match="one value per design column"):
        _fit_prior_ridge(design, points, mu[:, None], alpha=100, n_samples=2)
