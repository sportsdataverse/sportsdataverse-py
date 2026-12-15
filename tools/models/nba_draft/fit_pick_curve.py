"""Fit the NBA pick curves behind ``nba_draft_model`` and ``nba_rookie_projection``.

Each curve is ordinary least squares of a realized value on the pick:
``value = intercept + b1*log(pick) + b2*(pick/60)``, or the log term alone when the
two-term fit is not decreasing over picks 1-60 (a curve must never rank a later pick higher). It is fit on draft
classes 2003-2015 of ``tests/fixtures/nba_draft/pick_corpus.parquet`` (see
``capture_pick_corpus.py``), with 2016-2019 held out.

The curves replace the combine-measurement models. On their own holdout
those ranked career value at Spearman 0.048 among drafted players, against
0.455 for the pick alone. Two walk-forward rebuilds with college production,
college RAPM, college seasons and EuroLeague production did not beat the pick
by a detectable margin either. A curve is monotone in the pick, so it ranks
exactly as the pick does: it ties the pick baseline by construction and adds
a value scale.

Writes ``sportsdataverse/nba/models/nba_draft_value.json`` (``career_value``,
``value_4y``) and ``nba_rookie_projection.json`` (``rookie_value``, ``soph_value``,
``rookie_min``). Prints the holdout Spearman of each curve next to the pick's.

``value_4y``, ``rookie_value`` and ``soph_value`` also carry an 80% interval and the
level re-gate record, copied from ``regate_results.json`` (run
``regate_pick_curves.py`` first). The re-gate FAILED its level gate (the curves sit
low on 2016-2019); the owner shipped the intervals anyway (2026-12-15), so the
artifacts record the override next to the failed gates.

Run: ``uv run python tools/models/nba_draft/fit_pick_curve.py`` (offline).
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import polars as pl

from sportsdataverse.nba.nba_draft_constants import spearman_corr

CORPUS = Path("tests/fixtures/nba_draft/pick_corpus.parquet")
MODELS = Path("sportsdataverse/nba/models")
TRAIN = (2003, 2015)
HOLDOUT = (2016, 2019)
BASIS = ["log_pick", "pick_over_60"]
REGATE = Path("tools/models/nba_draft/regate_results.json")
# labels that ship an 80% interval (value_4y also ships its curve); see REGATE_PREREGISTRATION.md
INTERVAL_LABELS = {"draft_value": ["value_4y"], "rookie_projection": ["rookie_value", "soph_value"]}
OVERRIDE = {
    "decisions": [
        {"date": "2026-12-15T20:56Z", "owner_words": "Ship the intervals anyway", "scope": "the 80% interval columns"},
        {
            "date": "2026-12-15T23:03Z",
            "owner_words": "Accept both",
            "scope": "the two point-level changes the intervals need: the proj_value_4y column and the proj_soph_value rescale",
        },
    ]
}


def basis(pick: np.ndarray, k: int = 2) -> np.ndarray:
    p = np.asarray(pick, dtype=float)
    return np.column_stack([np.log(p), p / 60.0][:k])


def fit_curve(pick: np.ndarray, y: np.ndarray) -> dict:
    """Two-term fit; when it is not decreasing over picks 1-60, the log-only fit (monotone iff b1 < 0)."""
    for k in (2, 1):
        A = np.column_stack([np.ones(len(pick)), basis(pick, k)])
        beta, *_ = np.linalg.lstsq(A, np.asarray(y, dtype=float), rcond=None)
        curve = {"intercept": float(beta[0]), "coef": [float(b) for b in beta[1:]]}
        if np.all(np.diff(apply_curve(curve, np.arange(1, 61))) < 0):
            return curve
    raise AssertionError("no decreasing pick curve: the label does not fall with the pick")


def apply_curve(curve: dict, pick: np.ndarray) -> np.ndarray:
    coef = np.asarray(curve["coef"], dtype=float)
    return curve["intercept"] + basis(pick, len(coef)) @ coef


def holdout_metrics(corpus: pl.DataFrame, curves: dict) -> dict:
    """Holdout Spearman of each curve next to the pick's."""
    hold = corpus.filter(pl.col("draft_year").is_between(*HOLDOUT))
    metrics = {}
    for t, c in curves.items():
        pred = apply_curve(c, hold["overall_pick"].to_numpy())
        metrics[t] = {
            "holdout_spearman_curve": round(spearman_corr(pred, hold[t].to_numpy()), 4),
            "holdout_spearman_pick": round(spearman_corr(-hold["overall_pick"].to_numpy(), hold[t].to_numpy()), 4),
            "holdout_n": hold.height,
        }
    return metrics


def fit_all(corpus: pl.DataFrame, targets: list[str]) -> tuple[dict, dict]:
    train = corpus.filter(pl.col("draft_year").is_between(*TRAIN))
    curves = {t: fit_curve(train["overall_pick"].to_numpy(), train[t].to_numpy()) for t in targets}
    return curves, holdout_metrics(corpus, curves)


def artifact(name: str, curves: dict, metrics: dict, intervals: dict | None = None) -> dict:
    out = {
        "league": "nba",
        "kind": "pick_curve",
        "model": name,
        "basis": BASIS,
        "curves": curves,
        "train_classes": list(TRAIN),
        "holdout_classes": list(HOLDOUT),
        "baseline": "pick rank (Spearman of -overall_pick)",
        "holdout": metrics,
        "training_script": "tools/models/nba_draft/fit_pick_curve.py",
        "corpus": str(CORPUS).replace("\\", "/"),
    }
    if intervals:
        out["intervals"] = intervals
        out["regate"] = {
            "preregistration": "tools/models/nba_draft/REGATE_PREREGISTRATION.md",
            "results": str(REGATE).replace("\\", "/"),
            "verdict": "FAIL (level gate); shipped by owner override",
            "override": {**OVERRIDE, "changes": override_changes(name, intervals)},
        }
    return out


def override_changes(name: str, intervals: dict) -> list[str]:
    """What the override ships for one model, every number formatted from the interval records (none typed)."""
    out = []
    for t, iv in intervals.items():
        bias = iv["holdout_relative_bias"]
        if t == "value_4y":
            diag = iv["diagnostic_2020_2022_relative_bias"]
            out.append(
                f"new point column proj_value_4y: its level FAILED the gate (2016-2019 bias {bias:.3f} vs +/-0.15; "
                f"2020-2022 diagnostic bias {diag:.3f}), shipped with its 80% interval"
            )
        elif iv["design"] == "recent":
            old = iv["replaced_pooled_curve"]
            out.append(
                f"proj_{t} point curve rescaled by {old['scale']:.4f} (rank unchanged): the rescaled curve's 2016-2019 "
                f"bias is {bias:.3f} (FAIL vs +/-0.15); the old curve's was {old['holdout_relative_bias']:.3f}, never "
                "gated. Shipped with its 80% interval"
            )
        else:
            out.append(f"proj_{t}: 80% interval added; the point curve is unchanged (2016-2019 bias {bias:.3f}, FAIL)")
    return out


def regate_intervals(corpus: pl.DataFrame, curves: dict, labels: list[str]) -> dict:
    """Copy each re-gated label's curve and 80% interval from ``regate_results.json`` (``regate_pick_curves.py``).

    The re-gate selected a level design per label on training classes only. ``pooled`` is the curve this script
    fits (asserted equal); ``recent`` is that curve rescaled (asserted equal to the rescale recomputed here), which
    replaces it so the shipped interval sits around the curve it was validated with. The replaced curve's scale
    and holdout bias are recorded. Every number comes from the results file or is computed here, none is typed.
    """
    from tools.models.nba_draft.regate_pick_curves import RECENT_CLASSES, fit_design

    res = json.loads(REGATE.read_text(encoding="utf-8"))["labels"]
    train = corpus.filter(pl.col("draft_year").is_between(*TRAIN))
    hold = corpus.filter(pl.col("draft_year").is_between(*HOLDOUT))
    out = {}
    for t in labels:
        rec = res[t]
        pooled = curves[t]
        expected = fit_design(train, t, rec["selected"], (TRAIN[1] - RECENT_CLASSES + 1, TRAIN[1]))
        assert np.allclose(rec["curve"]["coef"], expected["coef"], rtol=0, atol=1e-9), t
        assert abs(rec["curve"]["intercept"] - expected["intercept"]) < 1e-9, t
        curves[t] = rec["curve"]
        m = rec["holdout"]
        out[t] = {
            "design": rec["selected"],
            "bands": rec["interval_bands"],
            "q": rec["interval_q"],
            "q_se": rec["interval_q_se"],
            "nominal": 0.8,
            "holdout_coverage80": m["coverage80"],
            "holdout_coverage80_ci95": m["coverage80_ci95"],
            "holdout_relative_bias": m["relative_bias"],
            "holdout_relative_bias_ci95": m["relative_bias_ci95"],
            "holdout_mae_ratio": m["mae_ratio"],
            "holdout_gates": rec["holdout_gates"],
        }
        if "diagnostic_2020_2022" in rec:
            out[t]["diagnostic_2020_2022_relative_bias"] = rec["diagnostic_2020_2022"]["relative_bias"]
        if rec["selected"] == "recent":
            y = hold[t].to_numpy()
            old = apply_curve(pooled, hold["overall_pick"].to_numpy())
            out[t]["replaced_pooled_curve"] = {
                "curve": pooled,
                "scale": round(rec["curve"]["intercept"] / pooled["intercept"], 6),
                "holdout_relative_bias": round(float((old - y).mean() / y.mean()), 4),
                "gated": False,
            }
    return out


def main() -> None:
    corpus = pl.read_parquet(CORPUS)
    assert corpus["player_id"].n_unique() == corpus.height, "a player appears twice in the corpus"
    assert not corpus.select("draft_year", "overall_pick").is_duplicated().any(), "a draft slot appears twice"
    for name, file, targets in (
        ("draft_value", "nba_draft_value.json", ["career_value", "value_4y"]),
        ("rookie_projection", "nba_rookie_projection.json", ["rookie_value", "soph_value", "rookie_min"]),
    ):
        curves, _ = fit_all(corpus, targets)
        intervals = regate_intervals(corpus, curves, INTERVAL_LABELS[name])
        metrics = holdout_metrics(corpus, curves)
        (MODELS / file).write_text(
            json.dumps(artifact(name, curves, metrics, intervals), indent=2) + "\n", encoding="utf-8", newline="\n"
        )
        for t, m in metrics.items():
            print(
                f"{name}.{t}: holdout Spearman curve {m['holdout_spearman_curve']} vs pick {m['holdout_spearman_pick']} (n={m['holdout_n']})"
            )
        print(f"wrote {MODELS / file}")


if __name__ == "__main__":
    main()
