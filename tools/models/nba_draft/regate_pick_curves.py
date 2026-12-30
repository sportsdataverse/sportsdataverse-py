"""Level and interval re-gate of the NBA pick curves, exactly as ``REGATE_PREREGISTRATION.md`` fixes it.

Gated labels: ``value_4y`` (``draft_value``), ``rookie_value`` and ``soph_value`` (``rookie_projection``);
``rookie_min`` is reported only. For each label:

1. Select the level design (``pooled`` or ``recent``) on a pseudo-holdout inside training (fit 2003-2011,
   score 2012-2015); the selected design is refit on 2003-2015.
2. 80% intervals: per pick band, the 10th / 90th percentiles of the training residuals, with endpoint SEs from
   a class-clustered bootstrap of the training classes (B=2000).
3. Score the 2016-2019 holdout once: rank tie, relative mean bias, MAE against the pick-mean baseline and
   interval coverage, each with a two-stage class-clustered bootstrap interval (B=4000).

``--diagnostic`` adds the 2020-2022 ``value_4y`` window (reported, not gated). ``--reserve`` scores the
2024-2025 rookie reserve, and refuses unless both rookie labels passed every holdout gate in this run's
in-memory ``run()`` output (``capture_pick_corpus.reserve_guard`` reads the committed results file instead).
The 95% intervals are percentile bootstraps over G=4 holdout classes (G=3 on 2020-2022): too few clusters to be
reliable, so they are reported, never gated.

Writes ``tools/models/nba_draft/regate_results.json``. Offline: reads ``tests/fixtures/nba_draft/``
(``pick_corpus.parquet`` and the ``post_*.parquet`` windows written by ``capture_pick_corpus.py --post``).

Run: ``uv run python tools/models/nba_draft/regate_pick_curves.py [--diagnostic] [--reserve]``.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl

from sportsdataverse.nba.nba_draft_constants import spearman_corr
from tools.models.nba_draft.fit_pick_curve import apply_curve, fit_curve

FIXTURES = Path("tests/fixtures/nba_draft")
CORPUS = FIXTURES / "pick_corpus.parquet"
RESULTS = Path("tools/models/nba_draft/regate_results.json")
PREREG = "tools/models/nba_draft/REGATE_PREREGISTRATION.md"
TRAIN = (2003, 2015)
HOLDOUT = (2016, 2019)
SELECT_FIT, SELECT_RECENT, SELECT_SCORE = (2003, 2011), (2007, 2011), (2012, 2015)
RECENT_CLASSES = 5
SELECT_TIE = 0.02  # within 2 percentage points of |relative bias|: take pooled
BANDS = ((1, 14), (15, 30), (31, 60))
Q_LO, Q_HI = 0.10, 0.90
LEVEL_BAND = 0.15
MAE_MARGIN = 1.02
COVERAGE_BAND = (0.75, 0.85)
RANK_TOL = 1e-4
B_TRAIN, B_HOLDOUT, SEED = 2000, 4000, 20261215
GATED = {"draft_value": ["value_4y"], "rookie_projection": ["rookie_value", "soph_value"]}
REPORTED = ["rookie_min"]


def _between(frame: pl.DataFrame, span: tuple[int, int]) -> pl.DataFrame:
    return frame.filter(pl.col("draft_year").is_between(*span))


def scale_curve(curve: dict, s: float) -> dict:
    """A curve times ``s`` (still a pick curve: intercept and coefficients scale together)."""
    return {"intercept": curve["intercept"] * s, "coef": [c * s for c in curve["coef"]]}


def fit_design(frame: pl.DataFrame, label: str, design: str, recent: tuple[int, int]) -> dict:
    """Fit ``pooled`` (the shipped OLS pick curve) or ``recent`` (pooled x mean(y)/mean(curve) on ``recent``)."""
    curve = fit_curve(frame["overall_pick"].to_numpy(), frame[label].to_numpy())
    if design == "pooled":
        return curve
    rec = _between(frame, recent)
    s = float(rec[label].mean()) / float(apply_curve(curve, rec["overall_pick"].to_numpy()).mean())
    return scale_curve(curve, s)


def select_design(corpus: pl.DataFrame, label: str) -> dict[str, Any]:
    """Pseudo-holdout inside training: the design with the smaller |relative bias| on 2012-2015 (pooled on a near-tie)."""
    fit, score = _between(corpus, SELECT_FIT), _between(corpus, SELECT_SCORE)
    y = score[label].to_numpy()
    bias = {}
    for design in ("pooled", "recent"):
        pred = apply_curve(fit_design(fit, label, design, SELECT_RECENT), score["overall_pick"].to_numpy())
        bias[design] = float((pred - y).mean() / y.mean())
    pick = "recent" if abs(bias["pooled"]) - abs(bias["recent"]) > SELECT_TIE else "pooled"
    return {"selected": pick, "pseudo_holdout_relative_bias": {k: round(v, 4) for k, v in bias.items()}}


def band_of(pick: np.ndarray) -> np.ndarray:
    out = np.full(len(pick), -1)
    for i, (lo, hi) in enumerate(BANDS):
        out[(pick >= lo) & (pick <= hi)] = i
    assert (out >= 0).all(), "a pick outside 1-60"
    return out


def residual_quantiles(curve: dict, frame: pl.DataFrame, label: str) -> list[list[float]]:
    """``[[q10, q90], ...]`` per pick band of the residuals ``y - curve``."""
    pick = frame["overall_pick"].to_numpy()
    r = frame[label].to_numpy() - apply_curve(curve, pick)
    b = band_of(pick)
    return [[float(np.quantile(r[b == i], Q_LO)), float(np.quantile(r[b == i], Q_HI))] for i in range(len(BANDS))]


def interval(curve: dict, q: list[list[float]], pick: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    pred, b = apply_curve(curve, pick), band_of(pick)
    qq = np.asarray(q)
    return pred + qq[b, 0], pred + qq[b, 1]


def pick_mean_baseline(train: pl.DataFrame, label: str, pick: np.ndarray) -> np.ndarray:
    """Each pick's mean label over the training classes; a slot with no training row takes the nearest slot's mean."""
    means = train.group_by("overall_pick").agg(pl.col(label).mean()).sort("overall_pick")
    slots, vals = means["overall_pick"].to_numpy(), means[label].to_numpy()
    return np.array([vals[np.argmin(np.abs(slots - p))] for p in pick])


def _cluster_index(classes: np.ndarray, rng: np.random.Generator, two_stage: bool) -> np.ndarray:
    groups = [np.flatnonzero(classes == c) for c in np.unique(classes)]
    picked = rng.integers(0, len(groups), len(groups))
    parts = [rng.choice(groups[g], len(groups[g])) if two_stage else groups[g] for g in picked]
    return np.concatenate(parts)


def train_endpoint_se(train: pl.DataFrame, label: str, design: str) -> tuple[list[list[float]], int]:
    """SE of each band's q10 / q90 over a class-clustered bootstrap of the training classes (refit each time).

    Returns the SEs and the number of redrawn resamples: under ``recent`` a resample holding none of the last
    five classes has no scale, so it is drawn again (about 0.2% of draws).
    """
    rng = np.random.default_rng(SEED)
    classes = train["draft_year"].to_numpy()
    recent = (TRAIN[1] - RECENT_CLASSES + 1, TRAIN[1])
    draws: list[list[list[float]]] = []
    redrawn = 0
    while len(draws) < B_TRAIN:
        # a resampled class keeps its draft year, so the recent window still means the last five classes
        boot = train[_cluster_index(classes, rng, two_stage=False)]
        if design == "recent" and _between(boot, recent).is_empty():
            redrawn += 1
            continue
        draws.append(residual_quantiles(fit_design(boot, label, design, recent), boot, label))
    return np.asarray(draws).std(axis=0, ddof=1).round(4).tolist(), redrawn


def score_window(
    frame: pl.DataFrame, label: str, curve: dict, q: list[list[float]], baseline: np.ndarray
) -> dict[str, Any]:
    """Every pre-registered metric on one window, with two-stage class-clustered bootstrap intervals."""
    pick, y = frame["overall_pick"].to_numpy(), frame[label].to_numpy()
    pred = apply_curve(curve, pick)
    lo, hi = interval(curve, q, pick)
    inside = (y >= lo) & (y <= hi)
    classes = frame["draft_year"].to_numpy()

    def stats(i: np.ndarray) -> tuple[float, float, float]:
        rel = (pred[i] - y[i]).mean() / y[i].mean()
        ratio = np.abs(pred[i] - y[i]).mean() / np.abs(baseline[i] - y[i]).mean()
        return float(rel), float(ratio), float(inside[i].mean())

    rng = np.random.default_rng(SEED)
    boot = np.array([stats(_cluster_index(classes, rng, two_stage=True)) for _ in range(B_HOLDOUT)])
    ci = np.quantile(boot, [0.025, 0.975], axis=0).T.round(4).tolist()
    rel, ratio, cov = stats(np.arange(len(y)))
    b = band_of(pick)
    return {
        "n": len(y),
        "classes": sorted({int(c) for c in classes}),
        "realized_mean": round(float(y.mean()), 4),
        "curve_mean": round(float(pred.mean()), 4),
        "relative_bias": round(rel, 4),
        "relative_bias_ci95": ci[0],
        "baseline_relative_bias": round(float((baseline - y).mean() / y.mean()), 4),
        "mae_curve": round(float(np.abs(pred - y).mean()), 4),
        "mae_pick_mean_baseline": round(float(np.abs(baseline - y).mean()), 4),
        "mae_ratio": round(ratio, 4),
        "mae_ratio_ci95": ci[1],
        "coverage80": round(cov, 4),
        "coverage80_ci95": ci[2],
        "coverage80_by_band": [round(float(inside[b == i].mean()), 4) for i in range(len(BANDS))],
        "spearman_curve": round(spearman_corr(pred, y), 6),
        "spearman_pick": round(spearman_corr(-pick.astype(float), y), 6),
    }


def holdout_verdict(m: dict[str, Any]) -> dict[str, bool]:
    return {
        "rank": abs(m["spearman_curve"] - m["spearman_pick"]) <= RANK_TOL,
        "level": abs(m["relative_bias"]) <= LEVEL_BAND,
        "accuracy": m["mae_ratio"] <= MAE_MARGIN,
        "coverage": COVERAGE_BAND[0] <= m["coverage80"] <= COVERAGE_BAND[1],
    }


def fit_label(corpus: pl.DataFrame, label: str) -> dict[str, Any]:
    """Select, fit on 2003-2015, and build the intervals of one label (no holdout row is read here)."""
    train = _between(corpus, TRAIN)
    sel = select_design(corpus, label)
    curve = fit_design(train, label, sel["selected"], (TRAIN[1] - RECENT_CLASSES + 1, TRAIN[1]))
    se, redrawn = train_endpoint_se(train, label, sel["selected"])
    return {
        **sel,
        "curve": curve,
        "interval_bands": [list(b) for b in BANDS],
        "interval_q": [[round(v, 6) for v in band] for band in residual_quantiles(curve, train, label)],
        "interval_q_se": se,
        "interval_q_se_redrawn": redrawn,
    }


def run(diagnostic: bool) -> dict[str, Any]:
    corpus = pl.read_parquet(CORPUS)
    assert corpus["player_id"].n_unique() == corpus.height
    train, hold = _between(corpus, TRAIN), _between(corpus, HOLDOUT)
    assert hold.height == 240, "the 2016-2019 holdout is 240 picks"
    out: dict[str, Any] = {"preregistration": PREREG, "labels": {}, "models": {}}
    for label in [*GATED["draft_value"], *GATED["rookie_projection"], *REPORTED]:
        fitted = fit_label(corpus, label)
        base = pick_mean_baseline(train, label, hold["overall_pick"].to_numpy())
        m = score_window(hold, label, fitted["curve"], fitted["interval_q"], base)
        fitted["holdout"] = m
        fitted["holdout_gates"] = holdout_verdict(m)
        out["labels"][label] = fitted
    if diagnostic:
        post = pl.read_parquet(FIXTURES / "post_2020_2022.parquet")
        f = out["labels"]["value_4y"]
        base = pick_mean_baseline(train, "value_4y", post["overall_pick"].to_numpy())
        f["diagnostic_2020_2022"] = score_window(post, "value_4y", f["curve"], f["interval_q"], base)
    for model, labels in GATED.items():
        out["models"][model] = {
            "holdout_pass": all(all(out["labels"][t]["holdout_gates"].values()) for t in labels),
            "reserve": "not reached" if model == "rookie_projection" else "n/a",
        }
    return out


def reserve(out: dict[str, Any]) -> dict[str, Any]:
    """The 2024-2025 rookie reserve: only after both rookie labels passed every holdout gate."""
    if not out["models"]["rookie_projection"]["holdout_pass"]:
        raise SystemExit("rookie_projection failed a holdout gate: the reserve stays unscored (pre-registration)")
    corpus = pl.read_parquet(CORPUS)
    train = _between(corpus, TRAIN)
    res = pl.read_parquet(FIXTURES / "post_2024_2025.parquet")
    windows = {
        "rookie_value": res,
        # the 2025 class has no second season yet; a 2024 pick who debuted in 2025-26 has none either
        "soph_value": res.filter((pl.col("draft_year") == 2024) & (pl.col("first_season").fill_null(0) != 2026)),
    }
    verdicts = {}
    for label, frame in windows.items():
        f = out["labels"][label]
        base = pick_mean_baseline(train, label, frame["overall_pick"].to_numpy())
        m = score_window(frame, label, f["curve"], f["interval_q"], base)
        m["not_played_through_2025_26"] = int(frame["first_season"].is_null().sum())
        f["reserve"] = m
        v = holdout_verdict(m)
        f["reserve_gates"] = {"level": v["level"], "coverage": v["coverage"]}
        verdicts[label] = all(f["reserve_gates"].values())
    out["models"]["rookie_projection"]["reserve"] = "pass" if all(verdicts.values()) else "fail"
    return out


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--diagnostic", action="store_true", help="also report value_4y on 2020-2022")
    ap.add_argument("--reserve", action="store_true", help="score the 2024-2025 rookie reserve (gated)")
    args = ap.parse_args(argv)
    out = run(args.diagnostic)
    if args.reserve:
        out = reserve(out)
    RESULTS.write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8", newline="\n")
    for label, f in out["labels"].items():
        m = f["holdout"]
        print(
            f"{label}: design={f['selected']} bias={m['relative_bias']:+.3f} {m['relative_bias_ci95']} "
            f"mae_ratio={m['mae_ratio']:.3f} {m['mae_ratio_ci95']} cov80={m['coverage80']:.3f} {m['coverage80_ci95']} "
            f"gates={f['holdout_gates']}"
        )
    print(json.dumps(out["models"]))
    print(f"wrote {RESULTS}")


if __name__ == "__main__":
    main()
