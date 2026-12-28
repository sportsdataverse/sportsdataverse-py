"""Fit ``PREGAME_PROB_CALIBRATION``: the college ``rated_priors`` pregame probability's temperature.

This is the pre-registered script, committed with the pre-registration on 2026-12-02 before any
projection was built. It is copied here so the shipped constant cites its fitting code. The statistics are
unchanged. Only the working directory and the ``fixture`` stage are new.

What the pre-registration fixed in advance:

* **The candidates.** C1 is a temperature, ``Phi(k * z)``. C2 is a games-played rating-uncertainty
  widening. The one with the lower TRAIN log loss is selected.
* **The seasons.** TRAIN is 2015-2020 and 2022-2025. 2026 is held out and scored once.
* **The rule, per league.** Each must hold on 2026:
  * R1: the Δ log loss upper 95% bound (CR1 SE, clustered by game date) is below 0.
  * R2: Brier is not worse by more than 2 SE.
  * R3: the calibration slope moves toward 1.
  * R4: mature games (both teams have at least 20 games) are not worse by more than 2 SE.

The stages run in order. The working directory is ``$SDV_PREGAME_CALIB_DIR``, or
``./pregame_calibration`` by default::

    uv run python tools/models/mbb_prediction/fit_pregame_calibration.py build --league wbb \\
        --seasons 2015 2016 2017 2018 2019 2020 2022 2023 2024 2025 2026   # projections + outcomes, no metrics
    uv run python tools/models/mbb_prediction/fit_pregame_calibration.py fit --league wbb  # TRAIN only -> frozen.json
    (commit frozen.json)
    uv run python tools/models/mbb_prediction/fit_pregame_calibration.py score   # the one held-out pass
    uv run python tools/models/mbb_prediction/fit_pregame_calibration.py fixture --league wbb --season 2025

The run that set the shipped constant is recorded next to this script.
``pregame_calibration_frozen.json`` is the train fit, committed before scoring.
``pregame_calibration_holdout.json`` is the one 2026 pass.

``score`` refuses to run unless ``frozen.json`` is committed and unmodified. It refuses to run a second
time once ``results/holdout.json`` exists. ``fixture`` writes one TRAIN season's eligible games to
``tests/fixtures/wbb_prediction/pregame_calibration_<season>.parquet``. Those games pin the shipped
constant in ``tests/mbb/test_mbb_pregame_projection.py``.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import math
import os
import subprocess
import sys
from collections.abc import Callable, Iterator
from pathlib import Path

import numpy as np
import polars as pl
from scipy.optimize import minimize_scalar
from scipy.stats import norm

HERE = Path(os.environ.get("SDV_PREGAME_CALIB_DIR", "pregame_calibration")).resolve()
CACHE = HERE / ".cache"
FIXTURES = Path(__file__).resolve().parents[3] / "tests" / "fixtures"
FIXTURE_COLS = ["game_id", "game_date", "season", "exp_home_margin", "home_games", "away_games", "prior_games", "y"]
RESULTS = HERE / "results"
FROZEN = HERE / "frozen.json"
HOLDOUT_OUT = RESULTS / "holdout.json"

LEAGUES = {"mbb": "mens", "wbb": "womens"}
TRAIN = [2015, 2016, 2017, 2018, 2019, 2020, 2022, 2023, 2024, 2025]
HOLDOUT = 2026
SEED = 20261202
N_BOOT = 2000
MATURE_GAMES = 20
EPS = 1e-12


# ------------------------------------------------------------------------------------ file io
def _atomic(path: Path, write: Callable[[Path], object]) -> None:
    """Write to a sibling temp file, then replace ``path``: an interrupted write never leaves a partial file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    write(tmp)
    os.replace(tmp, path)


@contextlib.contextmanager
def _lock(path: Path) -> Iterator[None]:
    """An exclusive lock file (O_EXCL); a stale one from a crashed run is removed by hand."""
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        sys.exit(f"{path} exists: another fit is running (remove it if a previous run crashed)")
    try:
        yield
    finally:
        os.close(fd)
        path.unlink(missing_ok=True)


# --------------------------------------------------------------------------------------- build
def build(lg: str, season: int) -> Path:
    """One season's published projections joined to outcomes; regular-season, completed, rated."""
    from sportsdataverse.mbb.mbb_pregame_projection import mbb_pregame_projections
    from sportsdataverse.mbb.mbb_team_ratings import _league_loaders

    out = CACHE / f"{lg}_{season}.parquet"
    if out.exists():
        return out
    league = LEAGUES[lg]
    proj = mbb_pregame_projections(season, league=league)
    load_schedule, _ = _league_loaders(league)
    sched = load_schedule([season])
    done_col = "status_type_completed" if "status_type_completed" in sched.columns else None
    outc = sched.select(
        pl.col("game_id").cast(pl.Int32),
        pl.col("season_type").cast(pl.Int64),
        pl.col("home_score").cast(pl.Float64),
        pl.col("away_score").cast(pl.Float64),
        (pl.col(done_col).cast(pl.Boolean) if done_col else pl.lit(True)).alias("completed"),
    ).unique("game_id", keep="first")
    rows = (
        proj.join(outc, on="game_id", how="inner", validate="1:1")
        .filter(
            (pl.col("season_type") == 2)
            & (pl.col("completed") == True)  # noqa: E712
            & pl.col("home_score").is_not_null()
            & pl.col("away_score").is_not_null()
            & (pl.col("home_score") != pl.col("away_score"))
            & pl.col("rated_home_prob").is_not_null()
            & pl.col("exp_home_margin").is_not_null()
        )
        .with_columns(
            (pl.col("home_score") > pl.col("away_score")).cast(pl.Int8).alias("y"),
            (pl.col("home_score") - pl.col("away_score")).alias("margin"),
        )
    )
    CACHE.mkdir(parents=True, exist_ok=True)
    _atomic(out, lambda tmp: rows.write_parquet(tmp))
    print(f"{lg} {season}: {proj.height} projected, {rows.height} eligible", flush=True)
    return out


# --------------------------------------------------------------------------------------- model
def _load(lg: str, seasons: list[int]) -> pl.DataFrame:
    return pl.concat(
        [pl.read_parquet(CACHE / f"{lg}_{s}.parquet") for s in seasons],
        how="diagonal_relaxed",
    )


def _arrays(df: pl.DataFrame, league: str) -> dict[str, np.ndarray]:
    from sportsdataverse.mbb.mbb_prediction_constants import PREGAME_PROB_CALIBRATION, PRESEASON_PRIOR, get_constants

    sd = get_constants(league).margin_sd
    m = df.get_column("exp_home_margin").to_numpy()
    # "old" is the closed form Phi(margin / margin_sd), the probability the temperature is fit against.
    # A re-run after PREGAME_PROB_CALIBRATION shipped reads a sharpened rated_home_prob, so the closed
    # form is rebuilt from the margin. The silent-no-op guard checks that the published column is the
    # shipped temperature applied to this margin.
    p_old = norm.cdf(m / sd)
    # the temperature ships only with the default prior blend (college_pregame_projections); other rows are
    # the closed form
    w_default = PRESEASON_PRIOR[league].weight
    k_row = np.where(df.get_column("prior_games").to_numpy() == w_default, PREGAME_PROB_CALIBRATION[league], 1.0)
    gap = float(np.max(np.abs(norm.cdf(k_row * m / sd) - df.get_column("rated_home_prob").to_numpy())))
    assert gap < 1e-9, f"rated_home_prob is not the shipped Phi(k * exp_home_margin / margin_sd): max gap {gap}"
    w = df.get_column("prior_games").to_numpy()
    nh = df.get_column("home_games").to_numpy().astype(float)
    na = df.get_column("away_games").to_numpy().astype(float)
    return {
        "m": m,
        "sd": np.full_like(m, sd),
        "inv": 1.0 / np.maximum(nh + w, 1.0) + 1.0 / np.maximum(na + w, 1.0),
        "p_old": p_old,
        "y": df.get_column("y").to_numpy().astype(float),
        "margin": df.get_column("margin").to_numpy(),
        "min_games": np.minimum(nh, na),
        "date": df.get_column("game_date").cast(pl.Utf8).to_numpy(),
        "season": df.get_column("season").to_numpy(),
    }


def p_c1(a: dict[str, np.ndarray], k: float) -> np.ndarray:
    """C1, temperature: Phi(k * margin / margin_sd)."""
    probability: np.ndarray = norm.cdf(k * a["m"] / a["sd"])
    return probability


def p_c2(a: dict[str, np.ndarray], tau: float) -> np.ndarray:
    """C2, rating uncertainty: Phi(margin / sqrt(margin_sd^2 + tau^2 * (1/(n_h+w) + 1/(n_a+w))))."""
    probability: np.ndarray = norm.cdf(a["m"] / np.sqrt(a["sd"] ** 2 + tau**2 * a["inv"]))
    return probability


def ll(p: np.ndarray, y: np.ndarray) -> np.ndarray:
    p = np.clip(p, EPS, 1 - EPS)
    loss: np.ndarray = -(y * np.log(p) + (1 - y) * np.log(1 - p))
    return loss


def brier(p: np.ndarray, y: np.ndarray) -> np.ndarray:
    squared_error: np.ndarray = (p - y) ** 2
    return squared_error


def cal_slope(p: np.ndarray, y: np.ndarray) -> tuple[float, float]:
    """Logistic recalibration y ~ a + b * logit(p) by Newton-Raphson: (intercept a, slope b)."""
    p = np.clip(p, 1e-9, 1 - 1e-9)
    x = np.column_stack([np.ones_like(p), np.log(p / (1 - p))])
    beta = np.zeros(2)
    for _ in range(100):
        mu = 1 / (1 + np.exp(-x @ beta))
        g = x.T @ (y - mu)
        h = (x * (mu * (1 - mu))[:, None]).T @ x
        step = np.linalg.solve(h, g)
        beta += step
        if np.max(np.abs(step)) < 1e-10:
            break
    return float(beta[0]), float(beta[1])


def ece(p: np.ndarray, y: np.ndarray, bins: int = 10) -> tuple[float, list[dict[str, float]]]:
    idx = np.minimum((p * bins).astype(int), bins - 1)
    tab: list[dict[str, float]] = []
    e = 0.0
    for b in range(bins):
        sel = idx == b
        n = int(sel.sum())
        if n == 0:
            tab.append({"bin": b, "n": 0})
            continue
        mp, my = float(p[sel].mean()), float(y[sel].mean())
        e += n / len(p) * abs(mp - my)
        tab.append({"bin": b, "n": n, "mean_p": round(mp, 4), "obs": round(my, 4)})
    return e, tab


def cr1(d: np.ndarray, cluster: np.ndarray) -> tuple[float, float]:
    """Mean of d and its CR1 cluster-robust SE: sqrt(G/(G-1) * sum_g (sum_i (d_i - dbar))^2) / N."""
    n, dbar = len(d), float(d.mean())
    _, inv = np.unique(cluster, return_inverse=True)
    s = np.bincount(inv, weights=d - dbar)
    g = len(s)
    return dbar, float(math.sqrt(g / (g - 1) * float((s**2).sum())) / n)


def slope_boot(p_old: np.ndarray, p_new: np.ndarray, y: np.ndarray, cluster: np.ndarray) -> dict[str, float]:
    """Paired cluster bootstrap of |b_new - 1| - |b_old - 1| (negative = new closer to 1)."""
    rng = np.random.default_rng(SEED)
    keys, inv = np.unique(cluster, return_inverse=True)
    members = [np.flatnonzero(inv == g) for g in range(len(keys))]
    diffs = []
    for _ in range(N_BOOT):
        pick = np.concatenate([members[g] for g in rng.integers(0, len(keys), len(keys))])
        bo = cal_slope(p_old[pick], y[pick])[1]
        bn = cal_slope(p_new[pick], y[pick])[1]
        diffs.append(abs(bn - 1) - abs(bo - 1))
    arr = np.asarray(diffs)
    return {
        "mean": float(arr.mean()),
        "sd": float(arr.std(ddof=1)),
        "lo": float(np.quantile(arr, 0.025)),
        "hi": float(np.quantile(arr, 0.975)),
    }


# ----------------------------------------------------------------------------------------- fit
def fit(lg: str) -> dict:
    league = LEAGUES[lg]
    assert HOLDOUT not in TRAIN
    a = _arrays(_load(lg, TRAIN), league)
    y = a["y"]
    base = float(ll(a["p_old"], y).mean())
    r1 = minimize_scalar(
        lambda k: ll(p_c1(a, k), y).mean(),
        bounds=(0.2, 1.5),
        method="bounded",
        options={"xatol": 1e-6},
    )
    r2 = minimize_scalar(
        lambda t: ll(p_c2(a, t), y).mean(),
        bounds=(0.0, 80.0),
        method="bounded",
        options={"xatol": 1e-5},
    )
    k, tau = round(float(r1.x), 4), round(float(r2.x), 3)
    ll1, ll2 = float(ll(p_c1(a, k), y).mean()), float(ll(p_c2(a, tau), y).mean())
    pick = "C1" if ll1 <= ll2 else "C2"
    # descriptive (not gating): per-season slope of the shipped probability, the margin's own OLS slope
    per_season = {}
    for s in TRAIN:
        sel = a["season"] == s
        per_season[str(s)] = {
            "n": int(sel.sum()),
            "slope_old": round(cal_slope(a["p_old"][sel], y[sel])[1], 4),
        }
    mslope = float(np.polyfit(a["m"], a["margin"], 1)[0])
    return {
        "league": lg,
        "train_seasons": TRAIN,
        "holdout_season": HOLDOUT,
        "n_train": int(len(y)),
        "train_ll_old": round(base, 6),
        "C1": {"k": k, "train_ll": round(ll1, 6)},
        "C2": {"tau": tau, "train_ll": round(ll2, 6)},
        "selected": pick,
        "train_slope_old": round(cal_slope(a["p_old"], y)[1], 4),
        "train_slope_selected": round(cal_slope(p_c1(a, k) if pick == "C1" else p_c2(a, tau), y)[1], 4),
        "descriptive": {"per_season": per_season, "margin_ols_slope": round(mslope, 4)},
    }


# --------------------------------------------------------------------------------------- score
def _committed_clean(path: Path) -> bool:
    rel = str(path.relative_to(_repo_root()))
    tracked = subprocess.run(
        ["git", "ls-files", "--error-unmatch", rel],
        cwd=_repo_root(),
        capture_output=True,
    )
    clean = subprocess.run(["git", "diff", "--quiet", "HEAD", "--", rel], cwd=_repo_root())
    return tracked.returncode == 0 and clean.returncode == 0


def _repo_root() -> Path:
    return Path(subprocess.check_output(["git", "rev-parse", "--show-toplevel"], cwd=HERE, text=True).strip())


def score_league(lg: str, frozen: dict) -> dict:
    league = LEAGUES[lg]
    a = _arrays(_load(lg, [HOLDOUT]), league)
    y, old = a["y"], a["p_old"]
    new = p_c1(a, frozen["C1"]["k"]) if frozen["selected"] == "C1" else p_c2(a, frozen["C2"]["tau"])
    d_ll, se_ll = cr1(ll(new, y) - ll(old, y), a["date"])
    d_br, se_br = cr1(brier(new, y) - brier(old, y), a["date"])
    a_old, b_old = cal_slope(old, y)
    a_new, b_new = cal_slope(new, y)
    sb = slope_boot(old, new, y, a["date"])
    mat = a["min_games"] >= MATURE_GAMES
    d_mat, se_mat = cr1(ll(new[mat], y[mat]) - ll(old[mat], y[mat]), a["date"][mat])
    e_old, t_old = ece(old, y)
    e_new, t_new = ece(new, y)
    strata: dict[str, dict[str, float]] = {}
    for name, sel in {
        "min_games_0_4": a["min_games"] < 5,
        "min_games_5_9": (a["min_games"] >= 5) & (a["min_games"] < 10),
        "min_games_10_19": (a["min_games"] >= 10) & (a["min_games"] < 20),
        "min_games_20_plus": mat,
        "tails_p<0.1_or_>0.9": (old < 0.1) | (old > 0.9),
    }.items():
        if sel.sum() < 50:
            strata[name] = {"n": int(sel.sum())}
            continue
        strata[name] = {
            "n": int(sel.sum()),
            "slope_old": round(cal_slope(old[sel], y[sel])[1], 4),
            "slope_new": round(cal_slope(new[sel], y[sel])[1], 4),
            "ll_old": round(float(ll(old[sel], y[sel]).mean()), 5),
            "ll_new": round(float(ll(new[sel], y[sel]).mean()), 5),
        }
    rule = {
        "R1_dll_upper_below_0": d_ll + 1.96 * se_ll < 0,
        "R2_dbrier_not_worse_2se": d_br <= 2 * se_br,
        "R3_slope_closer_to_1": abs(b_new - 1) < abs(b_old - 1),
        "R4_mature_dll_not_worse_2se": d_mat <= 2 * se_mat,
    }
    return {
        "league": lg,
        "season": HOLDOUT,
        "n": int(len(y)),
        "clusters_dates": int(len(np.unique(a["date"]))),
        "candidate": frozen["selected"],
        "param": frozen["C1"] if frozen["selected"] == "C1" else frozen["C2"],
        "old": {
            "brier": round(float(brier(old, y).mean()), 5),
            "log_loss": round(float(ll(old, y).mean()), 5),
            "cal_intercept": round(a_old, 4),
            "cal_slope": round(b_old, 4),
            "ece10": round(e_old, 4),
            "bins": t_old,
        },
        "new": {
            "brier": round(float(brier(new, y).mean()), 5),
            "log_loss": round(float(ll(new, y).mean()), 5),
            "cal_intercept": round(a_new, 4),
            "cal_slope": round(b_new, 4),
            "ece10": round(e_new, 4),
            "bins": t_new,
        },
        "paired": {
            "d_log_loss": [round(d_ll, 6), round(se_ll, 6)],
            "d_brier": [round(d_br, 6), round(se_br, 6)],
            "d_abs_slope_minus_1_boot": {k: round(v, 4) for k, v in sb.items()},
            "mature_d_log_loss": [round(d_mat, 6), round(se_mat, 6)],
            "mature_n": int(mat.sum()),
        },
        "strata_descriptive": strata,
        "rule": rule,
        "verdict": "ADOPT" if all(rule.values()) else "NO CHANGE",
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build")
    b.add_argument("--league", choices=list(LEAGUES), required=True)
    b.add_argument("--seasons", type=int, nargs="+", required=True)
    f = sub.add_parser("fit")
    f.add_argument("--league", choices=list(LEAGUES), required=True)
    sub.add_parser("score")
    x = sub.add_parser("fixture")
    x.add_argument("--league", choices=list(LEAGUES), required=True)
    x.add_argument("--season", type=int, required=True)
    args = ap.parse_args()

    if args.cmd == "fixture":
        if args.season not in TRAIN:
            sys.exit(f"the fixture is a TRAIN season ({TRAIN}); the held-out {HOLDOUT} is not copied out")
        dest = FIXTURES / f"{args.league}_prediction" / f"pregame_calibration_{args.season}.parquet"
        build(args.league, args.season)
        pl.read_parquet(CACHE / f"{args.league}_{args.season}.parquet").select(FIXTURE_COLS).sort(
            "game_date", "game_id"
        ).write_parquet(dest)
        print(dest)
    elif args.cmd == "build":
        for s in args.seasons:
            build(args.league, s)
    elif args.cmd == "fit":
        with _lock(HERE / ".fit.lock"):  # concurrent fits of the two leagues must not drop each other
            frozen = json.loads(FROZEN.read_text()) if FROZEN.exists() else {}
            if args.league in frozen:
                sys.exit(f"{args.league} is already frozen; a refit after freezing is not allowed")
            frozen[args.league] = fit(args.league)
            _atomic(FROZEN, lambda tmp: tmp.write_text(json.dumps(frozen, indent=1) + "\n"))
        print(json.dumps(frozen[args.league], indent=1))
    else:
        RESULTS.mkdir(parents=True, exist_ok=True)
        claim = RESULTS / ".scoring.claim"
        if HOLDOUT_OUT.exists() or claim.exists():
            sys.exit("the held-out season has already been scored (or a pass is in progress); it is scored once")
        try:  # atomically claim the one pass; the claim is never released, so a crash cannot re-open it
            os.close(os.open(claim, os.O_CREAT | os.O_EXCL | os.O_WRONLY))
        except FileExistsError:
            sys.exit("another scoring pass claimed the held-out season")
        if not (FROZEN.exists() and _committed_clean(FROZEN)):
            sys.exit("frozen.json must be committed and unmodified before the held-out pass")
        frozen = json.loads(FROZEN.read_text())
        assert set(frozen) == set(LEAGUES), f"freeze both leagues first: {sorted(frozen)}"
        out = {lg: score_league(lg, frozen[lg]) for lg in LEAGUES}
        _atomic(HOLDOUT_OUT, lambda tmp: tmp.write_text(json.dumps(out, indent=1) + "\n"))
        for lg, r in out.items():
            print(
                lg,
                r["verdict"],
                json.dumps({k: r[k] for k in ("n", "candidate", "param", "paired", "rule")}),
            )
            print("  old", {k: v for k, v in r["old"].items() if k != "bins"})
            print("  new", {k: v for k, v in r["new"].items() if k != "bins"})


if __name__ == "__main__":
    main()
