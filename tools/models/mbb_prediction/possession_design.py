"""The possession-input design comparison behind the college in-game WP refit (train_in_game_wp.py, docstring 4).

Run (any IP: the ESPN pbp / schedule / team-box releases)::

    uv run python tools/models/mbb_prediction/possession_design.py --league mbb
    uv run python tools/models/mbb_prediction/possession_design.py --league wbb

On the 2025 validation season only (fit 2022 + 2023, early stopping on 2025; the 2026 holdout and the 2024
confirmation season are not read), with the league's training design (``HFA_PRIOR_SHARE`` / ``KEEP_UNRATED``),
four possession designs differ in nothing else:

* ``has_ball_plus1``: ``home_has_ball`` under +1 (the 64b223691e boosters' design);
* ``none``: no possession input;
* ``has_ball_free``: ``home_has_ball`` unconstrained;
* ``possession_plus1``: ``home_possession`` under +1 (the refit's design).

Each is scored on every finished 2025 game with the rated prior and the game page's prior, on all plays
and on the last four minutes, with its xgboost total gain per feature and a paired game-clustered
bootstrap delta against ``has_ball_plus1``. Writes ``in_game_wp_<lg>_possession_design.json`` beside this
script.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
import xgboost as xgb

REPO = Path(__file__).resolve().parents[3]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from tools.models.mbb_prediction import train_in_game_wp as fit  # noqa: E402

HERE = Path(__file__).resolve().parent
_BASE = {"score_diff": 1, "sqrt_sec_left_60": 0, "pregame_logit": 1, "margin_per_sqrt_sec": 1}
_ORDER = ["score_diff", "sqrt_sec_left_60", "pregame_logit", "home_has_ball", "home_possession", "margin_per_sqrt_sec"]
DESIGNS: dict[str, dict[str, int]] = {
    "has_ball_plus1": {**_BASE, "home_has_ball": 1},
    "none": dict(_BASE),
    "has_ball_free": {**_BASE, "home_has_ball": 0},
    "possession_plus1": {**_BASE, "home_possession": 1},
}
LAST_SECONDS = 240.0


def compare(lg: str) -> dict[str, Any]:
    raws = {s: fit.season_raw(lg, s)[0] for s in (2022, 2023, 2025)}
    frames = {s: fit.training_frame(raws[s], fit.HFA_PRIOR_SHARE[lg], fit.KEEP_UNRATED[lg], s)[0] for s in raws}
    served = {
        "rated_prior": raws[2025],
        "hfa_prior": raws[2025].with_columns(pl.col("hfa_logit").alias("pregame_logit")),
    }
    tr = pl.concat([frames[2022], frames[2023]])
    out: dict[str, Any] = {
        "league": lg,
        "fit_seasons": [2022, 2023],
        "validation_season": 2025,
        "hfa_prior_share": fit.HFA_PRIOR_SHARE[lg],
        "keep_unrated": fit.KEEP_UNRATED[lg],
        "last_seconds": LAST_SECONDS,
        "designs": {},
    }
    sums: dict[str, dict[str, pl.DataFrame]] = {}
    for name, mono in DESIGNS.items():
        feats = [f for f in _ORDER if f in mono]
        params = {**fit._XGB_PARAMS, "monotone_constraints": "(" + ",".join(str(mono[f]) for f in feats) + ")"}

        def dm(df: pl.DataFrame, feats: list[str] = feats) -> xgb.DMatrix:
            return xgb.DMatrix(df.select(feats).to_numpy(), label=df["home_win"].to_numpy(), feature_names=feats)

        probe = xgb.train(
            params, dm(tr), 1000, evals=[(dm(frames[2025]), "val")], early_stopping_rounds=30, verbose_eval=False
        )
        rounds = int(probe.best_iteration) + 1
        booster = xgb.train(params, dm(tr), num_boost_round=rounds)
        cell: dict[str, Any] = {
            "features": feats,
            "monotone_constraints": params["monotone_constraints"],
            "rounds": rounds,
            "total_gain": {f: round(booster.get_score(importance_type="total_gain").get(f, 0.0), 3) for f in feats},
        }
        sums[name] = {}
        for prior, df in served.items():
            p = booster.inplace_predict(df.select(feats).to_numpy()).astype(np.float64)
            y = df["home_win"].to_numpy()
            last = (df["sec_left"] <= LAST_SECONDS).to_numpy()
            cell[prior] = fit.probability_metrics(y, p)
            cell[f"{prior}_last_{int(LAST_SECONDS)}s"] = fit.probability_metrics(y[last], p[last])
            rows = df.select("game_id", pl.col("home_win").alias("y")).with_columns(pl.Series("home_win_prob", p))
            sums[name][prior] = fit._game_sums(rows)
        out["designs"][name] = cell
        print(lg, name, rounds, {k: round(cell[k]["log_loss"], 5) for k in served}, cell["total_gain"], flush=True)
    for name in DESIGNS:
        if name != "has_ball_plus1":
            out["designs"][name]["minus_has_ball_plus1"] = {
                prior: fit.paired_deltas(sums[name][prior], sums["has_ball_plus1"][prior]) for prior in served
            }
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--league", default="mbb", choices=sorted(fit.LEAGUES))
    lg = ap.parse_args().league
    report = compare(lg)
    (HERE / f"in_game_wp_{lg}_possession_design.json").write_text(
        json.dumps(report, indent=2) + "\n", encoding="utf-8", newline="\n"
    )
