"""Fit the NFL closed-form pregame constants: margin, home win probability and (spine only) total.

The model, as Game on Paper applies it::

    margin = slope(k) * (home_rating - away_rating) + hfa * (not neutral)
    P(home win) = Phi(margin / win_prob_sd)
    total = avg_total + total_scale * (home_off + away_def + away_off + home_def)      (spine only)

``k`` is the games behind the WEAKER of the two as-of ratings, and ``slope(k)`` is one points-per-rating slope per
games-played bucket (``GAME_BUCKETS``), the convention of :func:`sportsdataverse.cfb.cfb_game_predict.slope_for_games`:
an OLS slope attenuates as its predictor gets noisier, and a two-game rating is far noisier than a ten-game one. A
single flat slope is fit too, for comparison only: on the walk-forward it is overconfident early in the season and
too timid late (``flat_by_games`` in the output).

Two rating inputs, each fit on its own scale (a constant fit on one rating means nothing on the other):

* ``summaries``: the NFL team summaries' ``net_adj_epa`` and ``valid_games`` (nfl-data stage 06), what Game on
  Paper's pregame page reads. Rebuilt as of each game with :func:`sportsdataverse.nfl.nfl_adjusted_epa_ledger` on the
  season's regular-season ``nfl_model_pbp`` plays from earlier weeks only. Each season's end-of-season rebuild must
  equal the published table (every team's games and rating) before it is used.
* ``spine``: the published ``nfl_ratings_weekly`` vintages (``adj_net``, ``games``; as of week ``W``'s first kickoff),
  the input ``NFL_CONSTANTS`` is applied to. Reported only: ``NFL_CONSTANTS`` stays as it is (see that module).

Pregame only: a game in week ``w`` gets the rating built from weeks ``< w`` (a playoff game: the whole regular
season), and both teams need ``MIN_PRIOR_GAMES`` (four) or more earlier regular-season games that season (see
there). Walk-forward by season: test season ``S`` is scored with constants fit on earlier seasons only. Two windows
are scored, every earlier season from ``--first`` (the default) and the trailing five; the trailing window replaces
the default only if its paired walk-forward log-loss gain has a (season, week) cluster 95% CI below zero.
``win_prob_sd`` is the probit scale fit by maximum likelihood on the training games' winners, the estimator for a
win probability, not the margin's residual SD (``margin_sd``, reported). The case is calibration: the residual SD left
the walk-forward probabilities too timid (``cal_slope_resid_sd`` in the output against ``cal_slope``); the paired
log-loss gain is not significant (``win_prob_sd_vs_residual_sd``). The market's ``market_win_prob_sd`` is fit the same
way, so the two are compared like for like (``cal_slope_market``).
The final constants are fit on every season of the chosen window through ``--last``; the current season's games so
far are then scored with them (never fit on, never cached; every run scores it again, so it guides nothing it
scores). ``run`` refuses to write constants that miss the gates (``GATES``), and records the code it ran.

``reproduce`` (offline) re-derives ``NFL_CONSTANTS["modern"]`` from the committed 2023 fixtures, the fit whose
script was lost: 2023 weeks 5-18, ``efficiency_ratings`` as of each week, 208 games, one flat slope.

Usage::

    uv run python tools/models/nfl_prediction/fit_pregame.py reproduce
    uv run python tools/models/nfl_prediction/fit_pregame.py run              # 2006-2025, scores 2026 so far
    uv run python tools/models/nfl_prediction/fit_pregame.py run --first 2023 --last 2025 --first-test 2025 --no-write
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import numpy as np
import polars as pl
from scipy.optimize import minimize, minimize_scalar
from scipy.stats import norm

from sportsdataverse._common.metrics import brier_score, calibration_table, log_loss_score
from sportsdataverse.wexp.scoring import ece

HERE = Path(__file__).parent
FIXTURES = HERE.parents[2] / "tests" / "fixtures" / "nfl_prediction"
OUT_JSON = HERE / "pregame_constants.json"
DEFAULT_WORK = HERE.parents[1] / "models" / "local" / "nfl_pregame"  # gitignored
SUMMARIES_URL = (
    "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/"
    "nfl_team_summaries/team_summaries_{season}.parquet"
)
WINDOWS: dict[str, int | None] = {"expanding": None, "trailing5": 5}
DEFAULT_WINDOW = "expanding"
# Four, not the team summaries' two: on 2-3 games the rating's slope drifted from about 21 points per net
# (2006-13) to about 6.5 (2014-25), so any fit on them ran twice too steep out of sample (walk-forward margin
# slope 0.54, calibration slope 0.48, while the market's was 1.05 on the same games). Weeks 5 on, as the lost
# NFL_CONSTANTS fit (2023 weeks 5-18) and the QB layer's pre-registered score.
MIN_PRIOR_GAMES = 4
GAME_BUCKETS: tuple[tuple[int, int], ...] = ((4, 5), (6, 8), (9, 99))
MIN_BUCKET_GAMES = 30
# the schedule keeps a relocated franchise's code of the day; nfl_model_pbp and the ratings use today's
RELOCATED = {"STL": "LA", "SD": "LAC", "OAK": "LV"}
N_BOOT, SEED = 2000, 7
# the per-season cache is keyed on this file's bytes, so a code change rebuilds (and re-checks) every season
CODE_TAG = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()[:12]


def _log(msg: str) -> None:
    print(msg, flush=True)


def bucket_label(lo: int, hi: int) -> str:
    return f"{lo}-{hi}"


# ---------------------------------------------------------------- fit / predict


def probit_scale(x: np.ndarray, margin: np.ndarray) -> float:
    """Maximum-likelihood ``sd`` of ``P(home win) = Phi(x / sd)`` on the decided games (a tie has no winner)."""
    dec = margin != 0
    x, y = x[dec], (margin[dec] > 0).astype(float)

    def nll(log_sd: float) -> float:
        q = np.clip(norm.cdf(x / np.exp(log_sd)), 1e-12, 1 - 1e-12)
        return float(-(y * np.log(q) + (1 - y) * np.log(1 - q)).sum())

    lo, hi = np.log(3.0), np.log(40.0)
    log_sd = float(minimize_scalar(nll, bounds=(lo, hi), method="bounded").x)
    if min(log_sd - lo, hi - log_sd) < 1e-3:  # the optimum is not inside the search interval
        raise RuntimeError(f"probit scale at the search bound: {np.exp(log_sd):.3f}")
    return float(np.exp(log_sd))


def fit_constants(df: pl.DataFrame, *, totals: bool, buckets: bool) -> dict:
    """OLS margin on the rating difference (one slope, or one per games bucket of ``k``) and ``home``, no intercept.

    ``margin_sd`` is the residual std (ddof 0), reported; ``win_prob_sd`` the probit scale of the fitted margins by
    maximum likelihood (:func:`probit_scale`), and ``market_win_prob_sd`` (when ``spread_line`` is present) the
    closing spread's, so the market's win probability is fit the same way as the model's.
    """
    diff, y = df["diff"].to_numpy(), df["margin"].to_numpy().astype(float)
    if buckets:
        k = df["k"].to_numpy()
        masks = [(k >= lo) & (k <= hi) for lo, hi in GAME_BUCKETS]
        for (lo, hi), m in zip(GAME_BUCKETS, masks, strict=True):
            if m.sum() < MIN_BUCKET_GAMES:
                raise ValueError(f"games bucket {lo}-{hi} has {int(m.sum())} training games (< {MIN_BUCKET_GAMES})")
        cols = [np.where(m, diff, 0.0) for m in masks]
    else:
        cols = [diff]
    x = np.column_stack([*cols, df["home"].to_numpy()])
    coef, *_ = np.linalg.lstsq(x, y, rcond=None)
    fitted = x @ coef
    out: dict = {"hfa": float(coef[-1]), "margin_sd": float((y - fitted).std()), "win_prob_sd": probit_scale(fitted, y)}
    if buckets:
        out["slope_by_games"] = {bucket_label(*b): float(c) for b, c in zip(GAME_BUCKETS, coef[:-1], strict=True)}
    else:
        out["points_per_net"] = float(coef[0])
    if totals:
        t = np.column_stack([np.ones(df.height), df["matchup_sum"].to_numpy()])
        tc, *_ = np.linalg.lstsq(t, df["total"].to_numpy().astype(float), rcond=None)
        out |= {"avg_total": float(tc[0]), "total_scale": float(tc[1])}
    mk = df.filter(pl.col("spread_line").is_not_null()) if "spread_line" in df.columns else df.clear()
    if mk.height:
        out["market_win_prob_sd"] = probit_scale(mk["spread_line"].to_numpy(), mk["margin"].to_numpy().astype(float))
    return out


def slope_expr(c: dict) -> pl.Expr:
    """The slope a game gets: its ``k`` bucket's, or the flat ``points_per_net``."""
    if "slope_by_games" not in c:
        return pl.lit(c["points_per_net"])
    expr = None
    for lo, hi in GAME_BUCKETS:
        cond = pl.col("k").is_between(lo, hi)
        v = c["slope_by_games"][bucket_label(lo, hi)]
        expr = pl.when(cond).then(pl.lit(v)) if expr is None else expr.when(cond).then(pl.lit(v))
    return expr.otherwise(None)  # type: ignore[union-attr]


def predict(df: pl.DataFrame, c: dict) -> pl.DataFrame:
    """Add ``pred_margin``, ``p_home``, ``p_market``, ``hfa`` (and ``pred_total`` when ``c`` has totals).

    ``p_home_resid_sd`` is ``p_home`` on the residual SD instead, for the comparison in the output.
    """
    out = df.with_columns(pred_margin=slope_expr(c) * pl.col("diff") + c["hfa"] * pl.col("home"), hfa=pl.lit(c["hfa"]))
    spread = out["spread_line"].fill_null(np.nan).to_numpy()
    out = out.with_columns(
        p_home=pl.Series(norm.cdf(out["pred_margin"].to_numpy() / c["win_prob_sd"])),
        p_home_resid_sd=pl.Series(norm.cdf(out["pred_margin"].to_numpy() / c["margin_sd"])),
        # nflverse spread_line is the market's expected home margin (positive = home favored)
        p_market=pl.Series(norm.cdf(spread / c.get("market_win_prob_sd", np.nan))).fill_nan(None),
    )
    if "avg_total" in c:
        out = out.with_columns(pred_total=c["avg_total"] + c["total_scale"] * pl.col("matchup_sum"))
    return out


def train_seasons(test: int, first: int, window: int | None) -> list[int]:
    """Seasons a test season's constants are fit on: strictly earlier, from ``first`` (or the trailing ``window``)."""
    lo = first if window is None else max(first, test - window)
    return list(range(lo, test))


def walk_forward(
    df: pl.DataFrame, tests: list[int], first: int, window: int | None, *, totals: bool, buckets: bool
) -> pl.DataFrame:
    """Score each test season with constants fit on earlier seasons only."""
    frames = []
    for s in tests:
        seasons = train_seasons(s, first, window)
        if not seasons or max(seasons) >= s:
            raise RuntimeError(f"walk-forward leak: test {s}, train {seasons}")
        c = fit_constants(df.filter(pl.col("season").is_in(seasons)), totals=totals, buckets=buckets)
        frames.append(predict(df.filter(pl.col("season") == s), c))
    return pl.concat(frames)


# ---------------------------------------------------------------- metrics


def calibration_slope(y: np.ndarray, p: np.ndarray) -> tuple[float, float]:
    """Logistic recalibration ``y ~ a + b * logit(p)``: (intercept, slope); slope 1 = calibrated spread."""
    q0 = np.clip(p, 1e-6, 1 - 1e-6)
    z = np.log(q0 / (1 - q0))

    def nll(ab: np.ndarray) -> float:
        q = np.clip(1 / (1 + np.exp(-(ab[0] + ab[1] * z))), 1e-12, 1 - 1e-12)
        return float(-(y * np.log(q) + (1 - y) * np.log(1 - q)).sum())

    a, b = minimize(nll, np.array([0.0, 1.0]), method="Nelder-Mead", options={"xatol": 1e-8, "fatol": 1e-10}).x
    return float(a), float(b)


def cluster_ci(err_a: np.ndarray, err_b: np.ndarray, clusters: np.ndarray) -> tuple[float, float, float]:
    """Mean of ``err_a - err_b`` and its 95% CI from a (season, week) cluster bootstrap."""
    d = err_a - err_b
    keys, inv = np.unique(clusters, return_inverse=True)
    sums, ns = np.bincount(inv, weights=d), np.bincount(inv)
    idx = np.random.default_rng(SEED).integers(0, len(keys), size=(N_BOOT, len(keys)))
    boot = sums[idx].sum(1) / ns[idx].sum(1)
    lo, hi = np.percentile(boot, [2.5, 97.5])
    return float(d.mean()), float(lo), float(hi)


def _clusters(p: pl.DataFrame) -> np.ndarray:
    return (p["season"] * 100 + p["week"]).to_numpy()


def _logloss_each(y: np.ndarray, q: np.ndarray) -> np.ndarray:
    q = np.clip(q, 1e-15, 1 - 1e-15)
    return -(y * np.log(q) + (1 - y) * np.log(1 - q))


def _round(v: object) -> object:
    if isinstance(v, float):
        return round(v, 4)
    if isinstance(v, list):
        return [_round(x) for x in v]
    if isinstance(v, dict):
        return {k: _round(x) for k, x in v.items()}
    return v


def score(p: pl.DataFrame) -> dict:
    """MAE vs market and an HFA-only baseline, Brier / log loss vs market (paired CIs), ECE, calibration slope."""
    m, pm = p["margin"].to_numpy().astype(float), p["pred_margin"].to_numpy()
    err, hfa_only = np.abs(m - pm), np.abs(m - p["hfa"].to_numpy() * p["home"].to_numpy())
    out: dict = {
        "games": p.height,
        "mae": err.mean(),
        "rmse": np.sqrt(((m - pm) ** 2).mean()),
        "mae_hfa_only": hfa_only.mean(),
    }
    d, lo, hi = cluster_ci(err, hfa_only, _clusters(p))
    out |= {"dmae_vs_hfa_only": d, "dmae_vs_hfa_only_ci95": [lo, hi]}
    mk = p.filter(pl.col("spread_line").is_not_null())
    if mk.height:
        mm = mk["margin"].to_numpy().astype(float)
        e_mod, e_mkt = np.abs(mm - mk["pred_margin"].to_numpy()), np.abs(mm - mk["spread_line"].to_numpy())
        d, lo, hi = cluster_ci(e_mod, e_mkt, _clusters(mk))
        out |= {
            "market_games": mk.height,
            "mae_market": e_mkt.mean(),
            # the HFA-only margin on the same games, for the market's sign check
            "mae_hfa_only_market_games": np.abs(mm - mk["hfa"].to_numpy() * mk["home"].to_numpy()).mean(),
            "dmae_vs_market": d,
            "dmae_vs_market_ci95": [lo, hi],
        }
    decided = p.filter(pl.col("margin") != 0)  # ties (rare) have no winner to score
    y, q = (decided["margin"] > 0).cast(pl.Float64).to_numpy(), decided["p_home"].to_numpy()
    a, b = calibration_slope(y, q)
    out |= {
        "decided_games": decided.height,
        "brier": brier_score(y, q),
        "log_loss": log_loss_score(y, q),
        "ece": ece(y, q),
        "cal_intercept": a,
        "cal_slope": b,
        "winner_accuracy": float(((q >= 0.5) == (y == 1)).mean()),
    }
    if "p_home_resid_sd" in decided.columns:
        out["cal_slope_resid_sd"] = calibration_slope(y, decided["p_home_resid_sd"].to_numpy())[1]
    dm = decided.filter(pl.col("p_market").is_not_null())
    if dm.height:
        ym, qm, qk = (dm["margin"] > 0).cast(pl.Float64).to_numpy(), dm["p_home"].to_numpy(), dm["p_market"].to_numpy()
        db = cluster_ci((ym - qm) ** 2, (ym - qk) ** 2, _clusters(dm))
        dl = cluster_ci(_logloss_each(ym, qm), _logloss_each(ym, qk), _clusters(dm))
        out |= {
            "brier_market": brier_score(ym, qk),
            "dbrier_vs_market": db[0],
            "dbrier_vs_market_ci95": [db[1], db[2]],
            "log_loss_market": log_loss_score(ym, qk),
            "dlog_loss_vs_market": dl[0],
            "dlog_loss_vs_market_ci95": [dl[1], dl[2]],
            "ece_market": ece(ym, qk),
            "cal_slope_market": calibration_slope(ym, qk)[1],
        }
    if "pred_total" in p.columns:
        tk = p.filter(pl.col("total_line").is_not_null())  # both on the games with a line
        out |= {
            "total_games": tk.height,
            "mae_total": float((tk["total"] - tk["pred_total"]).abs().mean()),  # type: ignore[arg-type]
            "mae_total_market": float((tk["total"] - tk["total_line"]).abs().mean()),  # type: ignore[arg-type]
        }
    return {k: float(v) if isinstance(v, np.floating) else v for k, v in out.items()}


def by_games(p: pl.DataFrame) -> dict:
    """Scores per games bucket of ``k`` (regular season) and for the playoffs."""
    out = {}
    for lo, hi in GAME_BUCKETS:
        sub = p.filter(~pl.col("post") & pl.col("k").is_between(lo, hi))
        if sub.height:
            out[f"games_{bucket_label(lo, hi)}"] = score(sub)
    if p.filter(pl.col("post")).height:
        out["playoffs"] = score(p.filter(pl.col("post")))
    return out


def paired_log_loss(a: pl.DataFrame, b: pl.DataFrame, col_b: str = "p_home") -> dict:
    """Log loss of ``a.p_home`` minus ``b.<col_b>`` on the decided games both score, with its cluster 95% CI."""
    j = (
        a.filter(pl.col("margin") != 0)
        .select("game_id", "season", "week", "margin", "p_home")
        .join(b.select("game_id", _b=col_b), on="game_id", how="inner")
    )
    y = (j["margin"] > 0).cast(pl.Float64).to_numpy()
    d, lo, hi = cluster_ci(_logloss_each(y, j["p_home"].to_numpy()), _logloss_each(y, j["_b"].to_numpy()), _clusters(j))
    # the flag keeps the CI's sign in the json, where rounding to 4 dp can read 0.0
    return {"games": j.height, "dlog_loss": d, "ci95": [lo, hi], "ci_below_zero": hi < 0}


def choose_window(wf: dict[str, pl.DataFrame]) -> tuple[str, dict]:
    """The trailing window replaces the default only if its paired log-loss difference's cluster CI is below zero."""
    alt = [w for w in wf if w != DEFAULT_WINDOW][0]
    t = paired_log_loss(wf[alt], wf[DEFAULT_WINDOW])
    return (alt if t["ci_below_zero"] else DEFAULT_WINDOW), {
        "alt": alt,
        "dlog_loss_alt_minus_default": t["dlog_loss"],
        "ci95": t["ci95"],
    }


# ---------------------------------------------------------------- gates (summaries, the adopted input)

# Never widened or lowered to let a run pass. A failed gate means the constants do not ship until the cause is
# understood.
GATES = {
    # set from the first (flat-slope) run's HFA 2.42 and margin SD 13.40, 2026-12-10: a NFL HFA outside 0.5-4 or a
    # margin SD outside 11-16 is a broken input, not a finding
    "hfa": (0.5, 4.0),
    "margin_sd": (11.0, 16.0),
    # the shipped probit scale: set 2026-12-10 from its first run's 12.77 (the market's 11.41), the same band
    "win_prob_sd": (11.0, 16.0),
    # the walk-forward calibration slope, pooled and per regular-season games bucket; set 2026-12-10 before any
    # per-bucket result (e1041e51ea7). Its first by-bucket run read 0.48 / 1.16 / 1.04 / 1.18 at 2-3 / 4-5 / 6-8 /
    # 9+ games (flat slope 0.32 / 0.88 / 1.07 / 1.52), so 2-3 games are not projected (MIN_PRIOR_GAMES). Playoffs
    # (177 games, slope SE about 0.3) are reported, not gated.
    "cal_slope_by_games": (0.75, 1.35),
}


def check_gates(result: dict) -> list[str]:
    """The gates the summaries fit misses (empty: it passes)."""
    c, wf, fails = result["constants"], result["walk_forward"][result["window"]], []
    for k in ("hfa", "margin_sd", "win_prob_sd"):
        lo, hi = GATES[k]
        if not lo <= c[k] <= hi:
            fails.append(f"{k} {c[k]} outside [{lo}, {hi}]")
    if any(v <= 0 for v in c["slope_by_games"].values()):
        fails.append(f"non-positive slope in {c['slope_by_games']}")
    if not wf["mae_market"] < wf["mae_hfa_only_market_games"]:  # a flipped spread_line sign would fail this
        fails.append(f"market MAE {wf['mae_market']} not below HFA-only {wf['mae_hfa_only_market_games']}")
    if not wf["dmae_vs_hfa_only_ci95"][1] < 0:
        fails.append(f"no better than HFA-only: {wf['dmae_vs_hfa_only_ci95']}")
    lo, hi = GATES["cal_slope_by_games"]
    if not lo <= wf["cal_slope"] <= hi:
        fails.append(f"pooled calibration slope {wf['cal_slope']} outside [{lo}, {hi}]")
    for b, s in result["by_games"].items():
        if b != "playoffs" and not lo <= s["cal_slope"] <= hi:
            fails.append(f"{b} calibration slope {s['cal_slope']} outside [{lo}, {hi}]")
    return fails


# ---------------------------------------------------------------- data (network)


def load_games(seasons: list[int]) -> pl.DataFrame:
    """Completed regular-season and playoff games whose teams both have ``MIN_PRIOR_GAMES`` earlier REG games."""
    from sportsdataverse.nfl import load_nfl_schedule

    s = load_nfl_schedule(seasons).filter(pl.col("result").is_not_null())
    g = s.select(
        pl.col("game_id").cast(pl.Utf8),
        pl.col("season").cast(pl.Int64),
        pl.col("week").cast(pl.Int64),
        post=pl.col("game_type") != "REG",
        home_team=pl.col("home_team").replace(RELOCATED),
        away_team=pl.col("away_team").replace(RELOCATED),
        home=(pl.col("location") != "Neutral").cast(pl.Float64),
        margin=pl.col("result").cast(pl.Float64),
        total=pl.col("total").cast(pl.Float64),
        spread_line=pl.col("spread_line").cast(pl.Float64),
        total_line=pl.col("total_line").cast(pl.Float64),
    )
    # earlier games per team: _prior counts regular-season games (the gate), _prior_all playoff games too (the leak
    # check: a spine playoff rating also counts the team's earlier playoff games)
    long = pl.concat([g.select("season", "week", "post", team=c) for c in ("home_team", "away_team")])
    for side in ("home_team", "away_team"):
        n = (
            g.select("game_id", "season", "week", team=side)
            .join(long, on=["season", "team"], suffix="_r")
            .filter(pl.col("week_r") < pl.col("week"))
            .group_by("game_id")
            .agg((~pl.col("post")).sum().cast(pl.Int64).alias(f"{side}_prior"), pl.len().alias(f"{side}_prior_all"))
        )
        g = g.join(n, on="game_id", how="left").with_columns(
            pl.col(f"{side}_prior").fill_null(0), pl.col(f"{side}_prior_all").fill_null(0)
        )
    return g.filter((pl.col("home_team_prior") >= MIN_PRIOR_GAMES) & (pl.col("away_team_prior") >= MIN_PRIOR_GAMES))


def summaries_ratings(season: int, cutoffs: list[int], *, check_published: bool) -> pl.DataFrame:
    """Team summaries ``net_adj_epa`` and rated games as of each cutoff (REG plays with ``week < cutoff`` only)."""
    if not cutoffs:  # a season not yet past week 4: no game is projected
        return pl.DataFrame(
            schema={"season": pl.Int64, "cutoff": pl.Int64, "team": pl.String, "net": pl.Float64, "n": pl.Int64}
        )
    from sportsdataverse.nfl import load_nfl_model_pbp, nfl_adjusted_epa_ledger

    pbp = load_nfl_model_pbp([season]).filter(pl.col("season_type") == "REG")
    rows = []
    for w in cutoffs:
        prior = pbp.filter(pl.col("week") < w)
        if prior.height == 0:
            raise RuntimeError(f"{season} cutoff {w}: no plays before week {w}")
        per_team = (
            nfl_adjusted_epa_ledger(prior, influence=False)
            .group_by("team_id")
            .agg(
                pl.col("net_adj_epa").first().alias("net"),
                pl.col("net_adj_epa").n_unique().alias("_u"),
                pl.len().alias("n"),
            )
        )
        if (per_team["_u"] != 1).any():
            raise RuntimeError(f"{season} cutoff {w}: a team's ledger rows disagree on net_adj_epa")
        rows.append(per_team.drop("_u").with_columns(cutoff=pl.lit(w)))
    out = pl.concat(rows).select(
        pl.lit(season, dtype=pl.Int64).alias("season"),
        pl.col("cutoff").cast(pl.Int64),
        team="team_id",
        net="net",
        n=pl.col("n").cast(pl.Int64),
    )
    if check_published:
        from sportsdataverse._codegen_runtime import _fetch_release_parquet

        pub = _fetch_release_parquet(SUMMARIES_URL.format(season=season))
        # one row per franchise: the published pos_team is the rebuild's team abbreviation
        full = out.filter(pl.col("cutoff") == max(cutoffs))
        if pub.schema["pos_team"] != full.schema["team"]:
            raise TypeError(f"{season}: pos_team is {pub.schema['pos_team']}, the rebuild's team {full.schema['team']}")
        j = pub.select(team="pos_team", pub_n="valid_games", pub_net="net_adj_epa").join(full, on="team", how="full")
        # null-aware: a team on one side only, or a null value, counts as a mismatch
        bad = j.filter(
            pl.col("pub_n").ne_missing(pl.col("n"))
            | ((pl.col("pub_net") - pl.col("net")).abs().fill_null(float("inf")) > 1e-9)
        )
        if bad.height:
            raise RuntimeError(f"{season}: the rebuild does not equal the published team summaries: {bad.head(3)}")
    return out


def spine_ratings(season: int) -> pl.DataFrame:
    """Published ``nfl_ratings_weekly`` vintages (``as_of_week`` W holds games strictly before week W)."""
    from sportsdataverse.nfl import load_nfl_ratings_weekly

    v = load_nfl_ratings_weekly([season])
    return v.select(
        pl.col("season").cast(pl.Int64),
        pl.col("as_of_week").cast(pl.Int64).alias("cutoff"),
        team="team_id",
        net="adj_net",
        n=pl.col("games").cast(pl.Int64),
        off="adj_off_epa",
        dfn="adj_def_epa",
    )


def attach(games: pl.DataFrame, ratings: pl.DataFrame) -> pl.DataFrame:
    """Each team's latest same-season rating with ``cutoff <= game week`` (built from weeks < cutoff: pregame)."""
    r = ratings.with_columns(pl.col("season").cast(pl.Int64), pl.col("cutoff").cast(pl.Int64)).sort("cutoff")
    g = games.with_columns(pl.col("season").cast(pl.Int64), pl.col("week").cast(pl.Int64)).sort("week")
    for side, tag in (("home_team", "h"), ("away_team", "a")):
        if g.schema[side] != r.schema["team"]:
            raise TypeError(f"{side} {g.schema[side]} vs ratings team {r.schema['team']}")
        rr = r.rename(
            {c: f"{tag}_{c}" for c in r.columns if c not in ("season", "team", "cutoff")} | {"cutoff": f"{tag}_cutoff"}
        )
        g = g.join_asof(
            rr,
            left_on="week",
            right_on=f"{tag}_cutoff",
            by_left=["season", side],
            by_right=["season", "team"],
            strategy="backward",
            check_sortedness=False,  # both sides are sorted on the asof key above
        ).drop("team", strict=False)
    g = g.with_columns(diff=pl.col("h_net") - pl.col("a_net"))
    if "h_n" in g.columns:
        g = g.with_columns(k=pl.min_horizontal("h_n", "a_n"))
    if "h_off" in g.columns:
        g = g.with_columns(matchup_sum=pl.col("h_off") + pl.col("a_dfn") + pl.col("a_off") + pl.col("h_dfn"))
    # a rating on more games than the team had played before this one counts this game or a later one (an inclusive
    # cutoff, in either input); the backward as-of join alone cannot see that
    if "home_team_prior_all" in g.columns and "h_n" in g.columns:
        late = g.filter(
            (pl.col("h_n") > pl.col("home_team_prior_all")) | (pl.col("a_n") > pl.col("away_team_prior_all"))
        )
        if late.height:
            raise RuntimeError(f"leak: a rating on games not yet played, e.g. {late['game_id'].head(3).to_list()}")
    return g


def build(seasons: list[int], kind: str, work: Path, *, cache: bool) -> pl.DataFrame:
    """Games with as-of ratings for ``kind`` (``summaries`` / ``spine``), cached per season under ``work``."""
    work.mkdir(parents=True, exist_ok=True)
    frames = []
    for s in seasons:
        path = work / f"{kind}_{s}_{CODE_TAG}.parquet"
        if cache and path.exists():
            frames.append(pl.read_parquet(path))
            continue
        t0 = time.time()
        games = load_games([s])
        if kind == "summaries":
            reg_max = int(games.filter(~pl.col("post"))["week"].max() or 0)  # type: ignore[arg-type]
            cutoffs = list(range(MIN_PRIOR_GAMES + 1, reg_max + 2))
            ratings = summaries_ratings(s, cutoffs, check_published=cache)  # the live season's table moves nightly
        else:
            ratings = spine_ratings(s)
        if "home_team_prior_all" not in games.columns:  # attach's leak check needs it
            raise RuntimeError(f"{kind} {s}: games without earlier-game counts")
        frame = attach(games, ratings)
        missing = frame.filter(pl.col("diff").is_null() | pl.col("k").is_null())
        if missing.height:  # checked before the cache write, so a corrected source is fetched again
            raise RuntimeError(
                f"{kind} {s}: {missing.height} games without both ratings, e.g. {missing['game_id'].head(3).to_list()}"
            )
        if cache:
            frame.write_parquet(path)
        frames.append(frame)
        _log(f"  {kind} {s}: {time.time() - t0:.1f}s")
    return pl.concat(frames, how="diagonal_relaxed")


def drop_thin(df: pl.DataFrame) -> tuple[pl.DataFrame, int]:
    """Drop (and count) games whose weaker rating rests on fewer games than the first bucket.

    A rating can rest on fewer games than the schedule shows (a game the ledger drops); below the first bucket the
    projection is not shown, so the game is not scored.
    """
    thin = pl.col("k") < GAME_BUCKETS[0][0]
    return df.filter(~thin), df.filter(thin).height


# ---------------------------------------------------------------- the lost 2023 fit


def reproduce_lost_fit() -> dict:
    """Re-derive ``NFL_CONSTANTS['modern']`` from the committed 2023 fixtures (offline, one flat slope)."""
    from sportsdataverse.nfl.nfl_ratings import efficiency_ratings

    pbp = pl.read_parquet(FIXTURES / "pbp_2023_sample.parquet")
    res = pl.read_parquet(FIXTURES / "results_2023.parquet")
    frames = []
    for w in range(5, 19):
        r = efficiency_ratings(pbp.filter(pl.col("week") < w)).select(
            team="team_id", net="adj_net", off="adj_off_epa", dfn="adj_def_epa"
        )
        g = res.filter(pl.col("week") == w)
        for side, tag in (("home_team_id", "h"), ("away_team_id", "a")):
            if g.schema[side] != r.schema["team"]:
                raise TypeError(f"{side} {g.schema[side]} vs ratings team {r.schema['team']}")
            g = g.join(r.rename({c: f"{tag}_{c}" for c in ("net", "off", "dfn")}), left_on=side, right_on="team")
        frames.append(g)
    d = pl.concat(frames).select(
        diff=pl.col("h_net") - pl.col("a_net"),
        home=(~pl.col("neutral_site").cast(pl.Boolean)).cast(pl.Float64),
        margin=(pl.col("home_score") - pl.col("away_score")).cast(pl.Float64),
        total=(pl.col("home_score") + pl.col("away_score")).cast(pl.Float64),
        matchup_sum=pl.col("h_off") + pl.col("a_dfn") + pl.col("a_off") + pl.col("h_dfn"),
    )
    if d.height != 208:
        raise RuntimeError(f"the 2023 fixture walk has {d.height} games, not 208")
    c = fit_constants(d, totals=True, buckets=False)
    c.pop("win_prob_sd")  # the lost fit's win probability used the residual SD (margin_sd)
    return c


# ---------------------------------------------------------------- report


def plots(preds: pl.DataFrame, flat: pl.DataFrame, kind: str, out: Path) -> list[str]:
    """Reliability (model vs market, ECE), reliability by games bucket (bucket vs flat slope), margin calibration."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    def rel(ax, d: pl.DataFrame, col: str, label: str, color: str) -> None:
        y = (d["margin"] > 0).cast(pl.Float64).to_numpy()
        t = calibration_table(y, d[col].to_numpy(), n_bins=10)
        ax.plot(
            t["mean_pred"],
            t["mean_actual"],
            marker="o",
            ms=4,
            color=color,
            label=f"{label} (ECE {ece(y, d[col].to_numpy()):.3f})",
        )
        for r in t.iter_rows(named=True):
            ax.annotate(
                str(r["n"]),
                (r["mean_pred"], r["mean_actual"]),
                fontsize=6,
                color=color,
                xytext=(3, -8),
                textcoords="offset points",
            )

    files = []
    d = preds.filter((pl.col("margin") != 0) & pl.col("p_market").is_not_null())
    fig, ax = plt.subplots(figsize=(5.5, 5.5))
    ax.plot([0, 1], [0, 1], color="#999", lw=1, ls="--", label="perfect")
    rel(ax, d, "p_home", "model", "#1f77b4")
    rel(ax, d, "p_market", "market spread", "#d62728")
    ax.set(
        xlabel="predicted home win probability",
        ylabel="observed home win rate",
        title=f"NFL pregame ({kind}): walk-forward reliability\nbin counts beside points; ties dropped",
    )
    ax.legend(loc="upper left", fontsize=8)
    fig.tight_layout()
    files.append(f"reliability_{kind}.png")
    fig.savefig(out / files[-1], dpi=130)
    plt.close(fig)

    fig, axes = plt.subplots(1, len(GAME_BUCKETS), figsize=(4.5 * len(GAME_BUCKETS), 5), sharex=True, sharey=True)
    for ax, (lo, hi) in zip(axes.flat, GAME_BUCKETS, strict=True):
        cond = ~pl.col("post") & pl.col("k").is_between(lo, hi) & (pl.col("margin") != 0)
        ax.plot([0, 1], [0, 1], color="#999", lw=1, ls="--")
        rel(ax, preds.filter(cond), "p_home", "slope by games", "#1f77b4")
        rel(ax, flat.filter(cond), "p_home", "one flat slope", "#ff7f0e")
        ax.set_title(f"weaker team has {lo}-{hi} games" if hi < 99 else f"weaker team has {lo}+ games", fontsize=9)
        ax.legend(loc="upper left", fontsize=7)
    fig.supxlabel("predicted home win probability")
    fig.supylabel("observed home win rate")
    fig.suptitle(f"NFL pregame ({kind}): reliability by games behind the ratings (walk-forward)")
    fig.tight_layout()
    files.append(f"reliability_by_games_{kind}.png")
    fig.savefig(out / files[-1], dpi=130)
    plt.close(fig)

    b = (
        preds.with_columns(bin=(pl.col("pred_margin") / 3).round() * 3)
        .group_by("bin")
        .agg(
            pred=pl.col("pred_margin").mean(),
            act=pl.col("margin").mean(),
            n=pl.len(),
            se=pl.col("margin").std() / pl.len().sqrt(),
        )
        .filter(pl.col("n") >= 20)
        .sort("bin")
    )
    fig, ax = plt.subplots(figsize=(5.5, 5.5))
    lim = float(b["pred"].abs().max() or 10) + 3  # type: ignore[arg-type]
    ax.plot([-lim, lim], [-lim, lim], color="#999", lw=1, ls="--", label="perfect")
    ax.errorbar(b["pred"], b["act"], yerr=1.96 * b["se"], fmt="o", color="#1f77b4", label="model (mean, 95% CI)")
    ax.set(
        xlabel="predicted home margin (3-point bins, n >= 20)",
        ylabel="mean actual home margin",
        title=f"NFL pregame ({kind}): walk-forward margin calibration",
    )
    ax.legend(loc="upper left", fontsize=8)
    fig.tight_layout()
    files.append(f"margin_calibration_{kind}.png")
    fig.savefig(out / files[-1], dpi=130)
    plt.close(fig)
    return files


def run_input(kind: str, args: argparse.Namespace) -> dict:
    """Walk-forward both windows, choose one, fit the final constants, score the current season so far."""
    totals = kind == "spine"
    df, dropped = drop_thin(build(list(range(args.first, args.last + 1)), kind, args.work, cache=True))
    tests = list(range(args.first_test, args.last + 1))
    wf = {w: walk_forward(df, tests, args.first, n, totals=totals, buckets=True) for w, n in WINDOWS.items()}
    window, window_test = choose_window(wf)
    flat = walk_forward(df, tests, args.first, WINDOWS[window], totals=totals, buckets=False)
    final_seasons = train_seasons(args.last + 1, args.first, WINDOWS[window])
    final = fit_constants(df.filter(pl.col("season").is_in(final_seasons)), totals=totals, buckets=True)
    result: dict = {
        "constants": final,
        "window": window,
        "window_test": window_test,
        "fit_seasons": [final_seasons[0], final_seasons[-1]],
        "fit_games": df.filter(pl.col("season").is_in(final_seasons)).height,
        "dropped_thin_games": dropped,
        "walk_forward_test_seasons": [tests[0], tests[-1]],
        "walk_forward": {w: score(p) for w, p in wf.items()},
        "walk_forward_by_season": [{"season": s, **score(wf[window].filter(pl.col("season") == s))} for s in tests],
        "by_games": by_games(wf[window]),
        "flat_slope": {"walk_forward": score(flat), "by_games": by_games(flat)},
        # paired walk-forward log loss: one slope per games bucket minus one flat slope; the ML win_prob_sd minus the
        # residual SD on the same margins
        "buckets_vs_flat": paired_log_loss(wf[window], flat),
        "win_prob_sd_vs_residual_sd": paired_log_loss(wf[window], wf[window], col_b="p_home_resid_sd"),
    }
    if args.oos:
        oos_df, oos_dropped = drop_thin(build([args.oos], kind, args.work, cache=False))
        result["out_of_sample"] = {"season": args.oos, "games": 0, "dropped_thin_games": oos_dropped}
        if oos_df.height:  # before week 5 no game is projected
            oos = predict(oos_df, final)
            result["out_of_sample"] |= {
                "through_week": int(oos["week"].max() or 0),
                **score(oos),
                "by_games": by_games(oos),
            }
    if not args.no_plots:
        result["plots"] = plots(wf[window], flat, kind, args.work)
    return result


def provenance() -> dict:
    """The code that ran: git HEAD, whether this script differed from it, and the package version."""
    from importlib.metadata import PackageNotFoundError, version

    try:
        pkg = version("sportsdataverse")
    except PackageNotFoundError:
        pkg = "not installed"

    def git(*a: str) -> str:
        return subprocess.run(["git", *a], cwd=HERE, capture_output=True, text=True, check=False).stdout.strip()

    return {
        "git_head": git("rev-parse", "HEAD"),
        "script_modified_vs_head": bool(git("status", "--porcelain", "--", Path(__file__).name)),
        "script_sha256_12": CODE_TAG,
        "sportsdataverse": pkg,
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("reproduce", help="re-derive NFL_CONSTANTS['modern'] from the committed 2023 fixtures")
    r = sub.add_parser("run", help="walk-forward fit for both inputs")
    r.add_argument("--first", type=int, default=2006)
    r.add_argument("--last", type=int, default=2025)
    r.add_argument("--first-test", type=int, default=2011)
    r.add_argument("--oos", type=int, default=2026, help="season scored with the final constants (0: skip)")
    r.add_argument("--inputs", nargs="+", default=["summaries", "spine"], choices=["summaries", "spine"])
    r.add_argument("--work", type=Path, default=DEFAULT_WORK, help="cache + plots (gitignored)")
    r.add_argument("--no-plots", action="store_true")
    r.add_argument(
        "--no-write", action="store_true", help="write a dry-run json under --work, not pregame_constants.json"
    )
    args = ap.parse_args(argv)
    lost = reproduce_lost_fit()
    _log("lost 2023 fit: " + json.dumps(_round(lost)))
    if args.cmd == "reproduce":
        return 0
    if not (args.first < args.first_test <= args.last and (args.oos == 0 or args.oos > args.last)):
        ap.error("need --first < --first-test <= --last, and --oos 0 or a season after --last")
    if not args.no_plots:
        try:
            import matplotlib  # noqa: F401
        except ImportError:
            ap.error("the plots need matplotlib (uv sync --all-extras), or pass --no-plots")
    args.work.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    payload: dict = {
        "provenance": provenance(),
        "lost_2023_fit_reproduced": _round(lost),
        "game_buckets": [list(b) for b in GAME_BUCKETS],
    }
    for kind in args.inputs:
        payload[kind] = run_input(kind, args)
        _log(f"{kind}: {json.dumps(_round(payload[kind]['constants']))} window={payload[kind]['window']}")
    fails = check_gates(payload["summaries"]) if "summaries" in payload else []
    payload["gates"] = {"limits": {k: list(v) for k, v in GATES.items()}, "failed": fails}
    _log(f"elapsed {time.time() - t0:.0f}s; gates failed: {fails or 'none'}")
    text = json.dumps(_round(payload), indent=2, sort_keys=True) + "\n"
    why = (
        "gates failed"
        if fails
        else "--no-write"
        if args.no_write
        else "no summaries input"
        if "summaries" not in payload
        else ""
    )
    if why:
        path = args.work / "pregame_constants.dryrun.json"
        path.write_text(text, encoding="utf-8", newline="\n")
        _log(f"not written to {OUT_JSON.name} ({why}); see {path}")
        return 1 if fails else 0
    sha = hashlib.sha256(text.encode("utf-8")).hexdigest()
    write_pair(text, f"{sha}  {OUT_JSON.name}\n")
    _log(f"wrote {OUT_JSON}  sha256 {sha}")
    return 0


def write_pair(text: str, sidecar: str) -> None:
    """Stage the json and its sha256 sidecar, then swap both in.

    On a failure the previous pair is put back (a file that had none is removed), best effort per file, and the
    original error is raised.
    """
    side = OUT_JSON.with_name(OUT_JSON.name + ".sha256")
    old = {p: p.read_bytes() if p.exists() else None for p in (OUT_JSON, side)}
    staged = [(p.with_name(p.name + ".tmp"), p, t) for p, t in ((OUT_JSON, text), (side, sidecar))]
    try:
        for tmp, _, t in staged:
            tmp.write_text(t, encoding="utf-8", newline="\n")
        for tmp, p, _ in staged:
            os.replace(tmp, p)
    except OSError:
        for tmp, p, _ in staged:
            for undo in (lambda: tmp.unlink(missing_ok=True), lambda: restore(p, old[p])):
                try:
                    undo()
                except OSError:
                    pass
        raise


def restore(path: Path, content: bytes | None) -> None:
    """Put ``content`` back at ``path``, or remove ``path`` if it had none."""
    if content is None:
        path.unlink(missing_ok=True)
    else:
        path.write_bytes(content)


if __name__ == "__main__":
    sys.exit(main())
