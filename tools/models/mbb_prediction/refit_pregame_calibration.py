"""Refit the pregame temperature with each league's conference-target preseason prior.

The candidates, seasons and decision rule are in ``REFIT_PREREGISTRATION.md``, written before any
projection was built. The statistics are :mod:`fit_pregame_calibration`'s. The stages run in order, in
``$SDV_PREGAME_CALIB_DIR`` (``./pregame_calibration`` by default)::

    uv run python tools/models/mbb_prediction/refit_pregame_calibration.py build --league wbb --target conference \\
        --seasons 2015 2016 2017 2018 2019 2020 2022 2023 2024 2025 2026 2027
    uv run python tools/models/mbb_prediction/refit_pregame_calibration.py build --league wbb --target league \\
        --seasons 2026 2027
    uv run python tools/models/mbb_prediction/refit_pregame_calibration.py fit     # training seasons only
    (commit pregame_calibration_refit_frozen.json)
    uv run python tools/models/mbb_prediction/refit_pregame_calibration.py score   # the one pass
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import subprocess
import sys
from pathlib import Path

import numpy as np
import polars as pl
from scipy.optimize import minimize_scalar

sys.path.insert(0, str(Path(__file__).resolve().parent))
import fit_pregame_calibration as base  # noqa: E402

FROZEN = Path(__file__).with_name("pregame_calibration_refit_frozen.json")
SCORED = Path(__file__).with_name("pregame_calibration_refit_holdout.json")
TESTS = [2026, 2027]
#: What each league shipped when this was registered: (prior target, k).
SHIPPED = {"mbb": ("conference", 1.0), "wbb": ("league", 1.1603)}
CANDIDATE_TARGET = "conference"


def _cache(lg: str, target: str, season: int) -> Path:
    return base.CACHE / f"{lg}_{target}_{season}.parquet"


def build(lg: str, target: str, season: int) -> None:
    """One season's eligible games, projected with the prior regressed toward ``target``."""
    from sportsdataverse.mbb import mbb_prediction_constants as constants

    out = _cache(lg, target, season)
    if out.exists():
        return
    league = base.LEAGUES[lg]
    constants.PRESEASON_PRIOR[league] = dataclasses.replace(constants.PRESEASON_PRIOR[league], target=target)
    base.build(lg, season).replace(out)


def _load(lg: str, target: str, seasons: list[int]) -> dict[str, np.ndarray]:
    from sportsdataverse.mbb.mbb_prediction_constants import PRESEASON_PRIOR

    df = pl.concat([pl.read_parquet(_cache(lg, target, s)) for s in seasons], how="diagonal_relaxed")
    assert (df["prior_games"] == PRESEASON_PRIOR[base.LEAGUES[lg]].weight).all(), "a season was built with no prior"
    return base._arrays(df.sort("game_date", "game_id"), base.LEAGUES[lg]) | {
        "game_id": df.sort("game_date", "game_id")["game_id"].to_numpy()
    }


def fit(lg: str) -> dict[str, object]:
    """The training log-loss minimizer ``k`` on the conference-target blend."""
    a = _load(lg, CANDIDATE_TARGET, base.TRAIN)
    y = a["y"]
    best = minimize_scalar(
        lambda k: base.ll(base.p_c1(a, k), y).mean(), bounds=(0.2, 1.8), method="bounded", options={"xatol": 1e-6}
    )
    k = round(float(best.x), 4)
    return {
        "target": CANDIDATE_TARGET,
        "k": k,
        "train_seasons": base.TRAIN,
        "n_train": int(y.size),
        "train_ll_closed_form": round(float(base.ll(a["p_old"], y).mean()), 6),
        "train_ll": round(float(base.ll(base.p_c1(a, k), y).mean()), 6),
        "train_slope_closed_form": round(base.cal_slope(a["p_old"], y)[1], 4),
        "train_slope": round(base.cal_slope(base.p_c1(a, k), y)[1], 4),
        "train_slope_closed_form_by_season": {
            str(s): round(base.cal_slope(a["p_old"][a["season"] == s], y[a["season"] == s])[1], 4) for s in base.TRAIN
        },
    }


def _summary(p: np.ndarray, y: np.ndarray) -> dict[str, float]:
    a, b = base.cal_slope(p, y)
    return {
        "log_loss": round(float(base.ll(p, y).mean()), 5),
        "brier": round(float(base.brier(p, y).mean()), 5),
        "cal_intercept": round(a, 4),
        "cal_slope": round(b, 4),
        "ece10": round(base.ece(p, y)[0], 4),
    }


def score_league(lg: str, frozen: dict) -> dict[str, object]:
    """Candidate against shipped on the same games, per test season and pooled, and the registered rule."""
    old_target, old_k = SHIPPED[lg]
    old_a, new_a = _load(lg, old_target, TESTS), _load(lg, CANDIDATE_TARGET, TESTS)
    assert np.array_equal(old_a["game_id"], new_a["game_id"]) and np.array_equal(old_a["y"], new_a["y"])
    y, old, new = new_a["y"], base.p_c1(old_a, old_k), base.p_c1(new_a, frozen["k"])
    d_ll, d_br = base.ll(new, y) - base.ll(old, y), base.brier(new, y) - base.brier(old, y)
    out: dict[str, object] = {"shipped": {"target": old_target, "k": old_k}, "candidate": frozen["k"]}
    diffs = {}
    mature = (new_a["season"] == 2026) & (new_a["min_games"] >= base.MATURE_GAMES)
    for name, sel in {
        "2026": new_a["season"] == 2026,
        "2027": new_a["season"] == 2027,
        "both": np.ones(y.size, dtype=bool),
        "2026_mature": mature,
    }.items():
        ll_d, br_d = base.cr1(d_ll[sel], new_a["date"][sel]), base.cr1(d_br[sel], new_a["date"][sel])
        diffs[name] = (ll_d, br_d)
        out[name] = {
            "n": int(sel.sum()),
            "last_date": str(new_a["date"][sel].max()),
            "shipped": _summary(old[sel], y[sel]),
            "candidate": _summary(new[sel], y[sel]),
            "candidate_target_shipped_k": _summary(base.p_c1(new_a, old_k)[sel], y[sel]),
            "d_log_loss": [round(v, 6) for v in ll_d],
            "d_brier": [round(v, 6) for v in br_d],
        }
    b_old, b_new = base.cal_slope(old, y)[1], base.cal_slope(new, y)[1]
    (ll_all, se_all), (ll_27, _), (br_27, br_27_se) = diffs["both"][0], diffs["2027"][0], diffs["2027"][1]
    ll_mat, se_mat = diffs["2026_mature"][0]
    rule = {
        "R1_both_dll_upper_below_0": ll_all + 1.96 * se_all < 0,
        "R2_2027_dll_below_0_and_brier_not_worse": ll_27 < 0 and br_27 <= 2 * br_27_se,
        "R3_slope_toward_1_or_within_0.05": abs(b_new - 1) < abs(b_old - 1) or abs(b_new - 1) <= 0.05,
        "R4_2026_mature_not_worse_2se": ll_mat <= 2 * se_mat,
    }
    return out | {"rule": rule, "verdict": "ADOPT" if all(rule.values()) else "NO CHANGE"}


def main() -> None:
    """Command line entry point."""
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build")
    b.add_argument("--league", choices=list(base.LEAGUES), required=True)
    b.add_argument("--target", choices=["league", "conference"], required=True)
    b.add_argument("--seasons", type=int, nargs="+", required=True)
    sub.add_parser("fit")
    sub.add_parser("score")
    args = ap.parse_args()
    if args.cmd == "build":
        for s in args.seasons:
            build(args.league, args.target, s)
    elif args.cmd == "fit":
        if FROZEN.exists():
            sys.exit(f"{FROZEN.name} exists: the fit is frozen")
        FROZEN.write_text(json.dumps({lg: fit(lg) for lg in base.LEAGUES}, indent=1) + "\n")
        print(FROZEN.read_text())
    else:
        if SCORED.exists():
            sys.exit("the test seasons have already been scored; they are scored once")
        clean = subprocess.run(["git", "diff", "--quiet", "HEAD", "--", FROZEN.name], cwd=FROZEN.parent)
        tracked = subprocess.run(["git", "ls-files", "--error-unmatch", FROZEN.name], cwd=FROZEN.parent)
        if clean.returncode or tracked.returncode:
            sys.exit(f"commit {FROZEN.name} before scoring")
        frozen = json.loads(FROZEN.read_text())
        SCORED.write_text(json.dumps({lg: score_league(lg, frozen[lg]) for lg in base.LEAGUES}, indent=1) + "\n")
        print(SCORED.read_text())


if __name__ == "__main__":
    main()
