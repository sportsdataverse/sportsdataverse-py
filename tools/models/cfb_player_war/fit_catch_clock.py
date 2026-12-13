"""Fit the CFB catch-state clock constant for cfbWAR's air/yac WPA (owner decision 5).

    .venv/Scripts/python.exe tools/models/cfb_player_war/fit_catch_clock.py --data-dir <dir>

The air-WP state moves the clock forward by the time from the snap to the catch. nflfastR uses a flat
5.704673 s (``helper_add_ep_wp.R``; sdv-py ``nfl/ep_wp.py::_PASS_TIME_ELAPSED``). This script measures
the CFB analog from ESPN play timing. Results and diagnostics: ``catch_clock_report.md`` next to this file.

Measure. Every ESPN CFB play text opens with the stat crew's snap clock, ``(MM:SS)``. On an incomplete
pass the clock stops when the ball is dead and stays stopped until the next snap, so the snap clock minus
the next play's snap clock (same game and quarter; rows with no snap clock, such as timeouts and pre-snap
penalties, are skipped) is the clock run-off from snap to ball arrival. ``clock.displayValue`` gives a
second reading (``snap - display``), reported only as a diagnostic: on 13.8% of the 2026 sample it is
at or above the snap clock, i.e. it often is not updated to the end of the play.

Sample. Regular season, ``type.text == "Pass Incompletion"``, ``pass_attempt``, no sack, interception
or penalty flag, ``air_yards`` not null (the air/yac window), both snap clocks parsed and in the same
quarter, run-off in ``[1, MAX_DT]`` s. ``MAX_DT`` = 15 s is a physical bound: no pass lasts 15 s from
snap to dead ball, so a longer run-off is clock-keeping (a late stop, a missed start), not the play. Caps
of 20, 30 and 60 s and no cap are reported as a sensitivity.

Estimate. Mean run-off (the expected clock decrement), with the median and a 10% trimmed mean as
robustness checks (the trim by cumulative weight, exactly 10% per tail), and an OLS line on ``air_yards``. The proposed constant is that line evaluated at
the mean ``air_yards`` of the completions with non-zero yards after the catch, the only passes whose
WPA the constant moves: an incompletion's air WPA is its whole WPA, and a zero-YAC catch is all air.
95% CIs are percentile intervals from a bootstrap that resamples games.
"""

from __future__ import annotations

import argparse
import os
import urllib.request
from pathlib import Path

import numpy as np
import polars as pl

BASE = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_cfb_pbp"
NFL_PASS_TIME_ELAPSED = 5.704673
MAX_DT = 15
TWO_MIN = 120
SNAP_RE = r"^\((\d{1,2}):(\d{2})\)"
DISPLAY_RE = r"^(\d{1,2}):(\d{2})$"
COLS = [
    "game_id",
    "season_type",
    "game_play_number",
    "period",
    "clock.displayValue",
    "text",
    "type.text",
    "pass_attempt",
    "sack",
    "int",
    "penalty_flag",
    "air_yards",
    "completion",
    "yards_after_catch",
]


def load(data_dir: Path, season: int) -> pl.DataFrame:
    path = data_dir / f"espn_cfb_pbp_play_by_play_{season}.parquet"
    if not path.exists():  # a partial download never takes the cached name (as derive_depth.fetch)
        part = path.with_suffix(f".part{os.getpid()}")
        urllib.request.urlretrieve(f"{BASE}/play_by_play_{season}.parquet", part)
        os.replace(part, path)
    return pl.read_parquet(path, columns=COLS)


def mmss(col: str, pattern: str) -> pl.Expr:
    m = pl.col(col).str.extract_groups(pattern)
    return m.struct.field("1").cast(pl.Int64) * 60 + m.struct.field("2").cast(pl.Int64)


def build(df: pl.DataFrame, max_dt: int) -> tuple[pl.DataFrame, float, dict[str, int]]:
    """Return (incompletion sample, mean air_yards of the window's non-zero-YAC completions, filter counts)."""
    df = (
        df.filter(pl.col("season_type") == "regular")
        .with_columns(snap=mmss("text", SNAP_RE), display=mmss("clock.displayValue", DISPLAY_RE))
        .sort("game_id", "game_play_number")
    )
    snaps = df.filter(pl.col("snap").is_not_null()).select(
        "game_id",
        "game_play_number",
        pl.col("period").shift(-1).over("game_id").alias("next_period"),
        pl.col("snap").shift(-1).over("game_id").alias("next_snap"),
    )
    for k in ("game_id", "game_play_number"):
        assert df.schema[k] == snaps.schema[k], k
    df = df.join(snaps, on=["game_id", "game_play_number"], how="left")
    window = df.filter(
        (pl.col("pass_attempt").fill_null(False) == True)  # noqa: E712
        & (pl.col("sack").fill_null(False) == False)  # noqa: E712
        & (pl.col("penalty_flag").fill_null(False) == False)  # noqa: E712
        & pl.col("air_yards").is_not_null()
    )
    yac = window.filter(
        (pl.col("completion").fill_null(False) == True)  # noqa: E712
        & pl.col("yards_after_catch").is_not_null()
        & (pl.col("yards_after_catch") != 0)
    )
    counts = {"window_attempts": window.height, "nonzero_yac_completions": yac.height}
    inc = window.filter((pl.col("type.text") == "Pass Incompletion") & (pl.col("int").fill_null(False) == False))  # noqa: E712
    counts["incompletions"] = inc.height
    inc = inc.filter(pl.col("snap").is_not_null() & (pl.col("next_period") == pl.col("period")))
    counts["snap_pair_same_quarter"] = inc.height
    inc = inc.with_columns(
        dt=(pl.col("snap") - pl.col("next_snap")).cast(pl.Float64),
        dt_display=(pl.col("snap") - pl.col("display")).cast(pl.Float64),
        # Snap inside the last two minutes of a half (2nd or 4th quarter): the hurry-up window.
        two_min=pl.col("period").is_in([2, 4]) & (pl.col("snap") <= TWO_MIN),
    )
    counts["dt_le_0"] = inc.filter(pl.col("dt") <= 0).height
    counts["dt_gt_max"] = inc.filter(pl.col("dt") > max_dt).height
    inc = inc.filter(pl.col("dt").is_between(1, max_dt))
    counts["sample"] = inc.height
    return inc, float(yac["air_yards"].mean()), counts


def wquantile(y: np.ndarray, w: np.ndarray, q: float) -> float:
    o = np.argsort(y, kind="stable")
    cw = np.cumsum(w[o])
    return float(y[o][np.searchsorted(cw, q * cw[-1])])


def trimmed_mean(y: np.ndarray, w: np.ndarray, tail: float = 0.10) -> float:
    """Weighted mean of ``y`` without the lowest and highest ``tail`` of the total weight. An observation that
    straddles a cut keeps only its weight inside, so exactly ``tail`` goes from each end, ties included."""
    o = np.argsort(y, kind="stable")
    ys, ws = y[o], w[o]
    hi_c = np.cumsum(ws)
    lo_c, total = hi_c - ws, hi_c[-1]
    kept = np.clip(np.minimum(hi_c, (1 - tail) * total) - np.maximum(lo_c, tail * total), 0.0, None)
    return float((ys * kept).sum() / kept.sum())


# self-check: 10 equal weights drop one per tail; a tie at the cut is cut partway, not kept whole
assert trimmed_mean(np.arange(1.0, 11.0), np.ones(10)) == 5.5
assert abs(trimmed_mean(np.array([0.0, 0.0, 1.0, 1.0, 1.0]), np.ones(5)) - 2.5 / 4) < 1e-12


def estimates(y: np.ndarray, x: np.ndarray, w: np.ndarray, xbar_all: float) -> dict[str, float]:
    sw = w.sum()
    my, mx = (w * y).sum() / sw, (w * x).sum() / sw
    b = (w * (x - mx) * (y - my)).sum() / (w * (x - mx) ** 2).sum()
    a = my - b * mx
    return {
        "mean": my,
        "median": wquantile(y, w, 0.5),
        "trim10": trimmed_mean(y, w),
        "intercept": a,
        "slope_per_air_yd": b,
        "PROPOSED_at_yac_catch_mean_air": a + b * xbar_all,
    }


def fit(inc: pl.DataFrame, xbar_all: float, n_boot: int, seed: int) -> dict[str, tuple[float, float, float]]:
    """Point estimates with 95% percentile CIs from a bootstrap over games."""
    codes = inc["game_id"].rank("dense").cast(pl.Int64).to_numpy() - 1
    n_games = int(codes.max()) + 1
    y, x = inc["dt"].to_numpy(), inc["air_yards"].cast(pl.Float64).to_numpy()
    point = estimates(y, x, np.ones_like(y), xbar_all)
    rng = np.random.default_rng(seed)
    draws: dict[str, list[float]] = {k: [] for k in point}
    for _ in range(n_boot):
        w = np.bincount(rng.integers(0, n_games, n_games), minlength=n_games).astype(float)[codes]
        keep = w > 0
        for k, v in estimates(y[keep], x[keep], w[keep], xbar_all).items():
            draws[k].append(v)
    return {k: (point[k], *np.percentile(draws[k], [2.5, 97.5])) for k in point}


def show(label: str, sub: pl.DataFrame, xbar_all: float, n_boot: int, seed: int) -> None:
    print(f"-- {label}: n={sub.height} games={sub['game_id'].n_unique()}")
    for k, (p, lo, hi) in fit(sub, xbar_all, n_boot, seed).items():
        print(f"   {k:>28}: {p:7.4f}  95% CI [{lo:7.4f}, {hi:7.4f}]")


def report(season: int, data_dir: Path, n_boot: int, seed: int) -> None:
    raw = load(data_dir, season)
    inc, xbar_all, counts = build(raw, MAX_DT)
    print(f"\n== {season} regular season ==")
    print("filter counts:", counts)
    print(
        f"mean air_yards: non-zero-YAC completions {xbar_all:.3f}, sampled incompletions {inc['air_yards'].mean():.3f}"
    )
    print("run-off distribution (s, count):", inc["dt"].value_counts().sort("dt").rows())
    disp = inc.filter(pl.col("dt_display").is_not_null())
    print(
        f"diagnostic, display clock: n={disp.height} share snap-display<=0 {(disp['dt_display'] <= 0).mean():.3f}, "
        f"equal to run-off {(disp['dt_display'] == disp['dt']).mean():.3f}, "
        f"mean snap-display on (0,{MAX_DT}] {disp.filter(pl.col('dt_display') > 0)['dt_display'].mean():.3f}"
    )
    show("primary sample", inc, xbar_all, n_boot, seed)
    show("excluding the last 2 min of each half", inc.filter(pl.col("two_min") == False), xbar_all, n_boot, seed)  # noqa: E712
    print("cap sensitivity (cap, n, line at the evaluation point [95% CI], median):")
    for cap in (15, 20, 30, 60, None):
        sub = build(raw, cap if cap is not None else 1_000_000)[0]
        est = fit(sub, xbar_all, n_boot, seed)
        p, lo, hi = est["PROPOSED_at_yac_catch_mean_air"]
        print(f"   | {cap or 'none'} | {sub.height} | {p:.4f} [{lo:.4f}, {hi:.4f}] | {est['median'][0]:g} |")
    bins = (
        inc.with_columns(air_bin=(pl.col("air_yards").clip(-5, 30) // 5) * 5)
        .group_by("air_bin")
        .agg(pl.len().alias("n"), pl.col("dt").mean().round(3).alias("mean"), pl.col("dt").median().alias("median"))
        .sort("air_bin")
    )
    print("by air_yards bin (lower edge, n, mean, median):", bins.rows())


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--data-dir", type=Path, required=True)
    ap.add_argument("--seasons", type=int, nargs="+", default=[2026, 2025])
    ap.add_argument("--boot", type=int, default=2000)
    ap.add_argument("--seed", type=int, default=20261213)
    args = ap.parse_args()
    print(f"NFL _PASS_TIME_ELAPSED (nflfastR): {NFL_PASS_TIME_ELAPSED}  bootstrap reps: {args.boot}")
    for season in args.seasons:
        report(season, args.data_dir, args.boot, args.seed)


if __name__ == "__main__":
    main()
