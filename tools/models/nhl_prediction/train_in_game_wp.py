"""Train, evaluate and bundle the NHL in-game win-probability logistic.

Data: ``nhl_pbp_full`` event rows (CHANGE rows dropped) for the 2011-2026 seasons. The label is the
settled winner from the pbp's own GOAL events (``_settled_scores``: a shootout counts one goal), never the
schedule's score columns. The pregame anchor in training is an as-of xG-rating prior (games after each
season's first 20 dates; regular season and playoffs).

Split (season = game group, so no game straddles train and test):

* development 2011-2024: the spec (feature set and ``time_floor_sec``) is chosen by mean log loss over
  three forward folds (test 2022, 2023, 2024, each trained on every earlier development season). The
  simplest spec within 0.0001 of the best wins.
* holdout 2025-2026: never trained on. The first 2026-12-11 fit scored it; this fit's three form
  fixes came from that scoring, so the holdout has been seen once before this fit. The shipped model is the
  development fit that was scored, not a refit on the holdout.

Fit from the release, which is labeled correctly. ``season_pbp`` refuses a file whose game ids belong to
another season: a local copy with its 2014-2018 files one season off once cut a fit to 9 seasons.

Training rows exclude finished plays (a side ahead with no regulation clock left): the scorer settles
those to 1 / 0 and never reads the model there.

The holdout is scored twice: with the as-of prior, and with the constant home-ice prior
(``win_prob_from_margin(hfa)``) that ``nhl_game_story`` and the ``nhl_pbp_full`` WP columns use. The
2026-11-13 model it replaced (pinned in ``tests/fixtures/nhl_prediction/in_game_wp_baseline_2026_11_13.json``)
is scored on the same rows.

Run (``--pbp-dir`` reads ``play_by_play_<season>.parquet`` from a local nhl_pbp_full copy instead of the
release)::

    uv run python tools/models/nhl_prediction/train_in_game_wp.py [--pbp-dir DIR]

Reads the baseline ``tests/fixtures/nhl_prediction/in_game_wp_baseline_2026_11_13.json``. Writes
``sportsdataverse/nhl/models/nhl_in_game_wp.json``, the report
``tools/models/nhl_prediction/in_game_wp_nhl_holdout.json``, the partition
``tools/models/nhl_prediction/in_game_wp_nhl_partition.parquet`` (each game's split) and the gate fixtures
``tests/fixtures/nhl_prediction/in_game_wp_holdout_calibration.parquet`` and ``in_game_wp_golden_plays.parquet``.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import warnings
from pathlib import Path

import numpy as np
import polars as pl
from sklearn.exceptions import ConvergenceWarning
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from sportsdataverse.nhl import nhl_market
from sportsdataverse.nhl.nhl_loaders import load_nhl_pbp_full, load_nhl_schedules
from sportsdataverse.nhl.nhl_market import (
    _REG_SECONDS,
    _settle_decided,
    _wp_design,
    _wp_design_exprs,
    expected_goals,
    in_game_features,
    nhl_in_game_win_prob,
    win_prob_from_margin,
)
from sportsdataverse.nhl.nhl_prediction_constants import _settled_scores, as_of_ratings_split, get_constants
from sportsdataverse.nhl.nhl_team_ratings import adjust_rate_opponent, team_game_xg_rates

warnings.simplefilter("error", ConvergenceWarning)

DEV = list(range(2011, 2025))
HOLDOUT = [2025, 2026]
FOLDS = [2022, 2023, 2024]
ROOT = Path(__file__).resolve().parents[3]  # repo root, whatever the working directory
MODEL_PATH = ROOT / "sportsdataverse/nhl/models/nhl_in_game_wp.json"
REPORT_PATH = ROOT / "tools/models/nhl_prediction/in_game_wp_nhl_holdout.json"
PARTITION_PATH = ROOT / "tools/models/nhl_prediction/in_game_wp_nhl_partition.parquet"
FIXTURE_PATH = ROOT / "tests/fixtures/nhl_prediction/in_game_wp_holdout_calibration.parquet"
#: the model every fit is compared with (the 2026-11-13 6-coef logistic), pinned so a rerun does not score
#: the refit against itself
BASELINE_PATH = ROOT / "tests/fixtures/nhl_prediction/in_game_wp_baseline_2026_11_13.json"
STATE = [
    "game_id", "period", "period_type", "event_type", "game_seconds_remaining", "home_score", "away_score",
    "home_skaters", "away_skaters", "home_goalie_in", "away_goalie_in",
]  # fmt: skip
SPEC_B = [
    "score_diff", "score_diff_per_sqrt_time", "strength_diff", "home_goalie_pulled", "away_goalie_pulled",
    "pregame_logit_x_sqrt_time", "sqrt_time", "pregame_logit_x_overtime",
]  # fmt: skip
OLD_FORM = ["score_diff", "sqrt_sec_remaining", "strength_diff", "home_goalie_pulled", "away_goalie_pulled",
            "pregame_logit"]  # fmt: skip
TIME_FLOORS = [10, 30, 60, 120, 180, 300, 600]
BOOT = 1000
GOLDEN_PATH = ROOT / "tests/fixtures/nhl_prediction/in_game_wp_golden_plays.parquet"
_D = pl.col("home_score") - pl.col("away_score")
_P, _T = pl.col("period"), pl.col("game_seconds_remaining")
#: holdout game states the golden-value test pins, two plays each from different games
GOLDEN_CASES = {
    "P1 tied": (_P == 1) & (_D == 0),
    "P2 home up 1": (_P == 2) & (_D == 1),
    "P2 away up 2": (_P == 2) & (_D == -2),
    "P3 last 5:00 home up 1": (_P == 3) & _T.is_between(60, 300) & (_D == 1),
    "P3 last minute away up 1": (_P == 3) & _T.is_between(1, 59) & (_D == -1),
    "P3 under the time floor, tied": (_P == 3) & _T.is_between(1, 119) & (_D == 0),
    "home power play": (_P <= 3) & (pl.col("home_skaters") - pl.col("away_skaters") == 1),
    "away power play": (_P <= 3) & (pl.col("home_skaters") - pl.col("away_skaters") == -1),
    "home goalie pulled": (_P == 3) & (pl.col("home_goalie_in") == 0),
    "away goalie pulled": (_P == 3) & (pl.col("away_goalie_in") == 0),
    "end of regulation, tied": (_P == 3) & (_T == 0) & (_D == 0),
    "end of regulation, decided": (_P == 3) & (_T == 0) & (_D != 0),
    "overtime, tied": (_P == 4) & (_D == 0),
    "overtime goal": (_P == 4) & (_D != 0),
    "shootout": pl.col("period_type") == "SHOOTOUT",
}
GOLDEN_PRIORS = (0.62, 0.38)  # away from 0.5, so the prior terms are not multiplied by zero
HOLDOUT_NOTES = {
    "constant_prior": (
        "no holdout outcome enters the prior (only hfa, fit on 2022-23); the coefficients came from training rows "
        "whose as-of priors used constants fit through 2025-26"
    ),
    "asof_prior": (
        "near-holdout: the prior is built from the pbp xg column (xG model trained on 2010-2026) and avg_xgf "
        "(fit on 2022-23 .. 2025-26), which both saw 2025-26"
    ),
}


# ---- data ----


def asof_priors(pbp: pl.DataFrame, season: int) -> pl.DataFrame:
    """As-of pregame home win prob per game (every game after the season's first 20 dates)."""
    sched = load_nhl_schedules([season]).select(
        pl.col("game_id").cast(pl.Int64),
        pl.col("season"),
        pl.col("game_date").str.strptime(pl.Date, "%Y-%m-%d", strict=False).alias("date"),
        pl.col("home_team_abbr").alias("home_abbr"),
        pl.col("away_team_abbr").alias("away_abbr"),
        pl.lit(False).alias("neutral_site"),
    )
    rates = team_game_xg_rates(pbp, sched)
    const = get_constants("nhl")
    rows = []
    for d in sorted(rates["date"].unique().to_list())[20:]:
        as_of = as_of_ratings_split(rates, d)
        adj = adjust_rate_opponent(
            as_of, for_col="xgf", against_col="xga", hfa=const.hfa, avg=const.avg_xgf, shrink_k=const.shrink_k
        )
        m = dict(zip(adj["team"].to_list(), zip(adj["adj_for"].to_list(), adj["adj_against"].to_list())))
        for g in sched.filter(pl.col("date") == d).iter_rows(named=True):
            h, a = m.get(g["home_abbr"]), m.get(g["away_abbr"])
            if h is not None and a is not None:
                eh, ea = expected_goals(h[0], h[1], a[0], a[1], False, league="nhl")
                rows.append((g["game_id"], win_prob_from_margin(eh - ea, league="nhl")))
    return pl.DataFrame(rows, schema={"game_id": pl.Int64, "pregame_asof": pl.Float64}, orient="row")


def season_pbp(season: int, pbp_dir: str | None) -> pl.DataFrame:
    """One season's ``nhl_pbp_full`` rows, refusing a file that holds another season's games.

    NHL game ids start with the season's start year (``2014020001`` is 2014-15, season 2015), so a
    file whose ids do not is mislabeled: its games would match none of the season's schedule-keyed
    as-of priors and drop out of the fit without an error.
    """
    pbp = pl.read_parquet(Path(pbp_dir) / f"play_by_play_{season}.parquet") if pbp_dir else load_nhl_pbp_full([season])
    pbp = pbp.filter(pl.col("game_id").is_not_null()).with_columns(pl.col("game_id").cast(pl.Int64))
    wrong = pbp.filter(pl.col("game_id") // 1_000_000 != season - 1)["game_id"].unique()
    if wrong.len():
        raise ValueError(
            f"season {season}: {wrong.len()} games belong to another season (e.g. game_id {wrong.min()}); "
            "the pbp file is mislabeled"
        )
    return pbp


def season_events(season: int, pbp_dir: str | None) -> pl.DataFrame:
    """Event rows of one season with ``home_win`` and ``pregame_asof`` (null before the first 20 dates)."""
    pbp = season_pbp(season, pbp_dir)
    labels = _settled_scores(pbp).select(
        "game_id", (pl.col("home_goals") > pl.col("away_goals")).cast(pl.Int8).alias("home_win")
    )
    unfinished = labels.join(
        pbp.filter(pl.col("event_type") == "GAME_END").select("game_id").unique(), on="game_id", how="anti"
    )
    if unfinished.height:  # a label must be the final result, not a snapshot of a game in progress
        raise ValueError(f"season {season}: {unfinished.height} labeled games have no GAME_END row")
    priors = asof_priors(pbp, season)
    assert labels.schema["game_id"] == pbp.schema["game_id"] == priors.schema["game_id"]
    ev = (
        pbp.filter(pl.col("event_type") != "CHANGE")
        .select(STATE)
        .join(labels, on="game_id", how="inner", maintain_order="left")  # pbp order: games stay contiguous
        .join(priors, on="game_id", how="left", maintain_order="left")
        .with_columns(pl.lit(season).alias("season_end"))
    )
    joined = ev.filter(pl.col("pregame_asof").is_not_null())["game_id"].n_unique()
    print(f"  {season}: {ev.height:,} events, {ev['game_id'].n_unique()} games, {joined} joined to an as-of prior")
    # the priors are built from this pbp's own game dates, so nearly every one should find its game
    if priors.is_empty() or joined < 0.85 * priors.height:
        raise ValueError(f"season {season}: only {joined} of {priors.height} as-of priors matched a pbp game")
    return ev


def finished() -> pl.Expr:
    """Plays the scorer settles to 1 / 0 (``_settle_decided``: a lead with no regulation clock left); the fit never sees one.

    A shootout row never settles: it scores as tied (2011-2020 pbp adds the winner's shootout goal to the score on
    some shootout rows). The shipped 2026-12-11 fit (sportsdataverse-py f24a908be73) predates that rule and left out
    up to 2,439 such rows as finished, so this trainer no longer reproduces it exactly.
    """
    shootout = (pl.col("period_type") == "SHOOTOUT").fill_null(False)
    return (
        ((pl.col("period") > 3) | (pl.col("game_seconds_remaining") <= 0))
        & (pl.col("home_score") != pl.col("away_score"))
        & ~shootout
    )


def features(ev: pl.DataFrame, prior_col: str) -> pl.DataFrame:
    """:func:`in_game_features` per row with a per-game prior (one vectorized pass, not per game)."""
    feats = in_game_features(ev, pregame_home_prob=0.5)  # pregame_logit replaced below
    p = ev[prior_col]
    return feats.with_columns((p / (1 - p)).log().alias("pregame_logit"))


# ---- fit + score ----


def _extra_exprs(time_floor_sec: float) -> dict[str, pl.Expr]:
    """Search-only terms beyond the shipped registry (scaled strength and pulled goalies, an OT flag)."""
    scale = (pl.col("reg_sec_remaining") / _REG_SECONDS + time_floor_sec / _REG_SECONDS).sqrt()
    return {
        "strength_diff_per_sqrt_time": pl.col("strength_diff").cast(pl.Float64) / scale,
        "home_goalie_pulled_per_sqrt_time": pl.col("home_goalie_pulled").cast(pl.Float64) / scale,
        "away_goalie_pulled_per_sqrt_time": pl.col("away_goalie_pulled").cast(pl.Float64) / scale,
        "is_overtime_flag": pl.col("is_overtime").cast(pl.Float64),
    }


def design(feats: pl.DataFrame, names: list[str], time_floor_sec: float) -> np.ndarray:
    exprs = {**_wp_design_exprs(time_floor_sec), **_extra_exprs(time_floor_sec)}
    return feats.select([exprs[n].alias(n) for n in names]).to_numpy().astype(float)


def fit(X: np.ndarray, y: np.ndarray) -> tuple[np.ndarray, float]:
    """Unpenalized logistic on standardized columns, returned on the raw scale."""
    pipe = make_pipeline(StandardScaler(), LogisticRegression(C=np.inf, max_iter=5000))
    pipe.fit(X, y)
    sc, lr = pipe[0], pipe[1]
    coef = lr.coef_[0] / sc.scale_
    return coef, float(lr.intercept_[0] - np.sum(lr.coef_[0] * sc.mean_ / sc.scale_))


def sigmoid(z: np.ndarray) -> np.ndarray:
    return 1.0 / (1.0 + np.exp(-z))


def log_loss(y: np.ndarray, p: np.ndarray) -> float:
    p = np.clip(p, 1e-15, 1 - 1e-15)
    return float(-np.mean(y * np.log(p) + (1 - y) * np.log(1 - p)))


def ece(y: np.ndarray, p: np.ndarray, bins: int = 10) -> float:
    b = np.minimum((p * bins).astype(int), bins - 1)
    return float(
        sum(abs(p[b == k].mean() - y[b == k].mean()) * (b == k).sum() for k in range(bins) if (b == k).any()) / len(p)
    )


def calibration_line(y: np.ndarray, p: np.ndarray) -> tuple[float, float]:
    """Cox ``(a, b)`` in ``logit P(y) = a + b * logit(p)`` (IRLS; ``(0, 1)`` is ideal)."""
    p = np.clip(p, 1e-6, 1 - 1e-6)
    X = np.column_stack([np.ones_like(p), np.log(p / (1 - p))])
    beta = np.zeros(2)
    for _ in range(50):
        mu = sigmoid(X @ beta)
        step = np.linalg.solve(X.T @ (X * (mu * (1 - mu))[:, None]), X.T @ (y - mu))
        beta += step
        if np.abs(step).max() < 1e-10:
            break
    return float(beta[0]), float(beta[1])


def scores(y: np.ndarray, p: np.ndarray) -> dict:
    a, b = calibration_line(y, p)
    return {
        "n": int(len(y)),
        "brier": float(np.mean((p - y) ** 2)),
        "log_loss": log_loss(y, p),
        "ece": ece(y, p),
        "calibration_intercept": a,
        "calibration_slope": b,
        "mean_pred": float(p.mean()),
        "mean_actual": float(y.mean()),
    }


def search(dev: pl.DataFrame) -> list[dict]:
    feats = features(dev, "pregame_asof")
    y, yr = dev["home_win"].to_numpy(), dev["season_end"].to_numpy()
    late = ((feats["reg_sec_remaining"] <= 300) & (feats["is_overtime"] == 0)).to_numpy()
    cands = [("old_form", OLD_FORM, 0.0)]
    for c in TIME_FLOORS:
        cands.append(("B", SPEC_B, c))
    for c in (10, 30, 60, 120):
        cands += [
            ("B+s", [*SPEC_B, "strength_diff_per_sqrt_time"], c),
            (
                "B+sg",
                [
                    *SPEC_B,
                    "strength_diff_per_sqrt_time",
                    "home_goalie_pulled_per_sqrt_time",
                    "away_goalie_pulled_per_sqrt_time",
                ],
                c,
            ),  # fmt: skip
            (
                "B+sgo",
                [
                    *SPEC_B,
                    "strength_diff_per_sqrt_time",
                    "home_goalie_pulled_per_sqrt_time",
                    "away_goalie_pulled_per_sqrt_time",
                    "is_overtime_flag",
                ],
                c,
            ),  # fmt: skip
        ]
    out = []
    for name, cols, c in cands:
        X = design(feats, cols, c)
        lls, late_lls = [], []
        for t in FOLDS:
            tr, te = yr < t, yr == t
            coef, b0 = fit(X[tr], y[tr])
            p = sigmoid(X[te] @ coef + b0)
            lls.append(log_loss(y[te], p))
            late_lls.append(log_loss(y[te][late[te]], p[late[te]]))
        row = {"spec": name, "n_features": len(cols), "time_floor_sec": c, "fold_log_loss": lls,
               "mean_log_loss": float(np.mean(lls)), "mean_late_log_loss": float(np.mean(late_lls))}  # fmt: skip
        print(
            f"  {name:6s} c={c:4.0f}s  log loss {row['mean_log_loss']:.5f}  last-5-min {row['mean_late_log_loss']:.5f}"
        )
        out.append(row)
    return out


def choose(rows: list[dict]) -> dict:
    best = min(r["mean_log_loss"] for r in rows)
    near = [r for r in rows if r["mean_log_loss"] <= best + 1e-4 and r["spec"] != "old_form"]
    return min(near, key=lambda r: (r["n_features"], r["mean_log_loss"]))


# ---- holdout ----


def phase(feats: pl.DataFrame, ev: pl.DataFrame) -> np.ndarray:
    per = ev["period"].to_numpy()
    reg = feats["reg_sec_remaining"].to_numpy()
    return np.select(
        [per == 1, per == 2, (per == 3) & (reg > 300), (per == 3) & (reg <= 300), per >= 4],
        ["P1", "P2", "P3 to 5:00", "P3 last 5:00", "OT/SO"],
        default="other",
    )


def reliability(y: np.ndarray, p: np.ndarray) -> list[dict]:
    b = np.minimum((p * 10).astype(int), 9)
    return [
        {
            "bin_mid": (k + 0.5) / 10,
            "mean_pred": float(p[b == k].mean()),
            "mean_actual": float(y[b == k].mean()),
            "n": int((b == k).sum()),
        }  # fmt: skip
        for k in range(10)
        if (b == k).any()
    ]


def cluster_boot_diff(y, p_new, p_old, gid, metric, rng) -> list[float]:
    """95% interval of mean(metric_new - metric_old), resampling games (the cluster), not rows."""
    loss_new = metric(y, p_new)
    loss_old = metric(y, p_old)
    codes, inv = np.unique(gid, return_inverse=True)
    sums = np.bincount(inv, weights=loss_new - loss_old)
    counts = np.bincount(inv)
    draws = []
    for _ in range(BOOT):
        idx = rng.integers(0, len(codes), len(codes))
        draws.append(sums[idx].sum() / counts[idx].sum())
    return [float(np.percentile(draws, 2.5)), float(np.percentile(draws, 97.5))]


def _row_brier(y, p):
    return (p - y) ** 2


def _row_ll(y, p):
    p = np.clip(p, 1e-15, 1 - 1e-15)
    return -(y * np.log(p) + (1 - y) * np.log(1 - p))


def holdout(ho: pl.DataFrame, old: dict) -> tuple[dict, pl.DataFrame]:
    nhl_market._load_in_game_wp_artifact.cache_clear()
    const_prior = win_prob_from_margin(get_constants("nhl").hfa, league="nhl")
    ho = ho.with_columns(pl.lit(const_prior).alias("pregame_const"))
    report, fixture_rows = {}, []
    rng = np.random.default_rng(20261211)
    for mode, col in (("constant_prior", "pregame_const"), ("asof_prior", "pregame_asof")):
        games = [g for _, g in ho.filter(pl.col(col).is_not_null()).group_by("game_id", maintain_order=True)]
        sub = pl.concat(games)  # each game's rows contiguous, in pbp order
        # the shipped path: the public scorer, one call per game with that game's prior
        p_new = np.concatenate([nhl_in_game_win_prob(g, float(g[col][0]))["home_win_prob"].to_numpy() for g in games])
        feats = features(sub, col)
        # the scorer's finished-game rule applies to both, so the comparison is of the two fits
        p_old = _settle_decided(feats, sigmoid(_wp_design(feats, old) @ np.asarray(old["coef"]) + old["intercept"]))
        ok = np.isfinite(p_new) & np.isfinite(p_old)
        y, gid = sub["home_win"].to_numpy()[ok].astype(float), sub["game_id"].to_numpy()[ok]
        p_new, p_old = p_new[ok], p_old[ok]
        ph = phase(feats, sub)[ok]
        r = {"n_rows_unscored": int((~ok).sum()), "games": int(len(np.unique(gid)))}
        for name, p in (("refit", p_new), ("previous", p_old)):
            r[name] = scores(y, p)
            r[name]["by_phase"] = {k: scores(y[ph == k], p[ph == k]) for k in np.unique(ph)}
            r[name]["reliability"] = reliability(y, p)
            for row in r[name]["reliability"]:
                fixture_rows.append({"prior": mode, "model": name, "slice": "all", **row})
            for k in np.unique(ph):
                for row in reliability(y[ph == k], p[ph == k]):
                    fixture_rows.append({"prior": mode, "model": name, "slice": str(k), **row})
        # in_game_features zeroes the shootout rows' 1-v-0 empty nets, so this is real pulls only
        pulled = ((feats["home_goalie_pulled"] == 1) | (feats["away_goalie_pulled"] == 1)).to_numpy()[ok]
        lead1 = (
            (feats["score_diff"] == 1) & (feats["reg_sec_remaining"] <= 60) & (feats["is_overtime"] == 0)
        ).to_numpy()[ok]
        for name, p in (("refit", p_new), ("previous", p_old)):
            r[name]["pulled_goalie"] = scores(y[pulled], p[pulled])
            r[name]["home_up_one_last_minute"] = {
                "n": int(lead1.sum()), "mean_pred": float(p[lead1].mean()), "mean_actual": float(y[lead1].mean())
            }  # fmt: skip
        idx = np.r_[np.flatnonzero(gid[1:] != gid[:-1]), len(gid) - 1]  # each game's last scored row
        for name, p in (("refit", p_new), ("previous", p_old)):
            winner_wp = np.where(y[idx] == 1, p[idx], 1 - p[idx])
            r[name]["final_row_winner_wp_median"] = float(np.median(winner_wp))
        r["refit_minus_previous_ci95"] = {
            "brier": cluster_boot_diff(y, p_new, p_old, gid, _row_brier, rng),
            "log_loss": cluster_boot_diff(y, p_new, p_old, gid, _row_ll, rng),
        }
        report[mode] = r
        print(f"  {mode}: refit Brier {r['refit']['brier']:.4f} vs previous {r['previous']['brier']:.4f}; "
              f"ECE {r['refit']['ece']:.4f} vs {r['previous']['ece']:.4f}")  # fmt: skip
    return report, pl.DataFrame(fixture_rows)


def partition(dev: pl.DataFrame, ho: pl.DataFrame) -> pl.DataFrame:
    """One row per game the fit trained on or the holdout scored (``split``: ``train`` / ``holdout``)."""
    cols = [pl.col("season_end").first().cast(pl.Int32).alias("season")]
    asof = pl.col("pregame_asof").is_not_null().any().alias("has_asof_prior")
    return pl.concat([
        dev.group_by("game_id", maintain_order=True).agg(*cols, pl.lit("train").alias("split"), asof),
        ho.group_by("game_id", maintain_order=True).agg(*cols, pl.lit("holdout").alias("split"), asof),
    ]).sort("game_id")  # fmt: skip


def golden_plays(ev: pl.DataFrame) -> pl.DataFrame:
    """Holdout plays (:data:`GOLDEN_CASES`) with the shipped scorer's ``home_win_prob``.

    ``test_nhl_in_game_wp.py`` asserts :func:`nhl_in_game_win_prob` reproduces them, which pins every
    coefficient, the time floor and the finished-game rule of the model file the holdout gates scored.
    """
    nhl_market._load_in_game_wp_artifact.cache_clear()
    ev = ev.filter(pl.col("event_type") != "CHANGE").select(STATE)
    picks = []
    for case, cond in GOLDEN_CASES.items():
        rows = ev.filter(cond).unique("game_id", keep="first", maintain_order=True).head(len(GOLDEN_PRIORS))
        assert rows.height == len(GOLDEN_PRIORS), f"golden case {case!r}: only {rows.height} plays"
        picks.append(rows.with_columns(pl.lit(case).alias("case"), pl.Series("pregame_home_prob", GOLDEN_PRIORS)))
    out = pl.concat(picks)
    # one scorer call per prior, as a caller scores one game at a time
    wp = np.empty(out.height)
    for prior in GOLDEN_PRIORS:
        sel = out["pregame_home_prob"] == prior
        wp[sel.to_numpy()] = nhl_in_game_win_prob(out.filter(sel), prior)["home_win_prob"].to_numpy()
    return out.with_columns(pl.Series("home_win_prob", wp)).select("case", *STATE, "pregame_home_prob", "home_win_prob")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--pbp-dir", default=None, help="local dir of play_by_play_<season>.parquet (nhl_pbp_full)")
    ap.add_argument(
        "--golden-only",
        action="store_true",
        help=f"only rewrite {GOLDEN_PATH} from the committed model and the last holdout season (no fit)",
    )
    args = ap.parse_args()

    if args.golden_only:
        golden_plays(season_pbp(HOLDOUT[-1], args.pbp_dir)).write_parquet(GOLDEN_PATH)
        print(f"Wrote {GOLDEN_PATH}")
        return

    print("Loading seasons...")
    frames = {s: season_events(s, args.pbp_dir) for s in DEV + HOLDOUT}
    required = ["period", "game_seconds_remaining", "home_score", "away_score", "home_skaters", "away_skaters"]
    state_ok = pl.all_horizontal(pl.col(c).is_not_null() for c in required)
    dev = pl.concat([frames[s] for s in DEV]).filter(pl.col("pregame_asof").is_not_null() & state_ok & ~finished())
    print(f"Development: {dev.height:,} events, {dev['game_id'].n_unique():,} games")
    # trained_seasons below names the DEV range, so every season in it must reach the fit
    missing = sorted(set(DEV) - set(dev["season_end"].unique().to_list()))
    if missing:
        raise ValueError(f"development seasons with no usable rows: {missing}")

    print("Spec search (forward folds 2022-2024)...")
    rows = search(dev)
    chosen = choose(rows)
    print(f"Chosen: {chosen['spec']} time_floor_sec={chosen['time_floor_sec']}")
    if chosen["spec"] != "B":
        raise RuntimeError("the scorer's registry ships spec B; a different winner needs a registry change")

    feats = features(dev, "pregame_asof")
    X = design(feats, SPEC_B, chosen["time_floor_sec"])
    coef, intercept = fit(X, dev["home_win"].to_numpy())
    old = json.loads(BASELINE_PATH.read_text(encoding="utf-8"))
    artifact = {
        "league": "nhl",
        "features": SPEC_B,
        "coef": coef.tolist(),
        "intercept": intercept,
        "time_floor_sec": float(chosen["time_floor_sec"]),
        "trained_seasons": [DEV[0], DEV[-1]],
        "holdout_seasons": HOLDOUT,
        "trained_date": dt.date.today().isoformat(),
        "n_plays": int(dev.height),
        "n_games": int(dev["game_id"].n_unique()),
    }
    MODEL_PATH.write_text(json.dumps(artifact, indent=2) + "\n", encoding="utf-8", newline="\n")
    print(f"Wrote {MODEL_PATH}")

    print("Holdout 2025-2026...")
    ho = pl.concat([frames[s] for s in HOLDOUT])
    report, fixture = holdout(ho, old)
    REPORT_PATH.write_text(
        json.dumps(
            {
                "model": artifact,
                "previous_model": old,
                "search": rows,
                "chosen": chosen,
                "holdout": report,
                "holdout_notes": HOLDOUT_NOTES,
            },
            indent=2,
        )
        + "\n",  # fmt: skip
        encoding="utf-8",
        newline="\n",
    )
    fixture.write_parquet(FIXTURE_PATH)
    partition(dev, ho).write_parquet(PARTITION_PATH)
    golden_plays(frames[HOLDOUT[-1]]).write_parquet(GOLDEN_PATH)
    print(f"Wrote {REPORT_PATH}, {PARTITION_PATH}, {FIXTURE_PATH} and {GOLDEN_PATH}")


if __name__ == "__main__":
    main()
