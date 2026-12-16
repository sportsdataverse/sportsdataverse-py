"""Out-of-sample check of the college basketball transfer-impact model (men's and women's).

Every target season is scored by fits on strictly earlier seasons through the shipped
``sportsdataverse.mbb.mbb_transfer_impact`` code. Five forecasts of the change in adjusted margin:

* ``zero``     -- no change
* ``revert``   -- a ridge on last season's adjusted margin alone (mean reversion)
* ``net_only`` -- a ridge on net transfer talent alone (the football model's form)
* ``model``    -- both (what ``mbb_transfer_impact`` ships)
* ``counted``  -- both plus the number of transfers in: does how many came add anything?

The specification, the five-season window and alpha = 1 were fixed before this was run; the script
selects nothing. Intervals are 95% paired bootstraps of the difference in mean absolute error,
resampling whole seasons or whole teams. A bootstrap over five or six seasons is too narrow, so each
slice also gets a t interval on its season means and an exact sign-flip p-value.

Run (reads published releases only)::

    python -X utf8 tools/models/cbb_transfer_impact/evaluate.py [--early-games 5] [--flat] [--out DIR]

``--early-games N`` repeats the check with only the transfers who had played by their new team's Nth
game: the shipped moves count anyone who plays in the season, which nobody knows in October.
``--flat`` gives every player his team's average value (its margin / 5), so talent is team quality times
minutes: the box BPM weights were fitted on 2025-2026, after most targets, and this variant has none.
It keeps the replacement levels, which were fitted on 2014-2019 (men) and 2017-2021 (women).
"""

from __future__ import annotations

import argparse
import importlib
import itertools
from pathlib import Path

import numpy as np
import polars as pl
from scipy import stats

from sportsdataverse.mbb.mbb_loaders import load_mbb_player_boxscore
from sportsdataverse.mbb.mbb_player_value_constants import _played_rows
from sportsdataverse.wbb.wbb_loaders import load_wbb_player_boxscore

impact = importlib.import_module("sportsdataverse.mbb.mbb_transfer_impact")

#: First target with a full training window (men), or three training seasons (women, from 2018).
TARGETS = {"mens": range(2012, 2027), "womens": range(2021, 2027)}
FORECASTS = {
    "revert": ["prior_adj_em"],
    "net_only": ["net_transfer_talent"],
    "model": ["prior_adj_em", "net_transfer_talent"],
    "counted": ["prior_adj_em", "net_transfer_talent", "transfers_in"],
}
REPS, SEED = 5000, 20261215


def predictions(labeled: pl.DataFrame, targets: range) -> pl.DataFrame:
    """One row per rated target team-season with ``em_delta`` and every forecast."""
    keys = ["season", "team_id"]
    frames = []
    for season in targets:
        out = labeled.filter(pl.col("season") == season).drop_nulls(["prior_adj_em", "em_delta"])
        for name, feats in FORECASTS.items():
            scored = impact._score_season(labeled, season, feats, 1.0)
            out = out.join(scored.select(*keys, pl.col("pred_em_delta").alias(name)), on=keys, validate="1:1")
        frames.append(out)
    return pl.concat(frames).with_columns(pl.lit(0.0).alias("zero"))


def paired_ci(pred: pl.DataFrame, a: str, b: str, cluster: str) -> tuple[float, float, float]:
    """MAE(a) - MAE(b) with a 95% interval from resampling whole ``cluster`` values."""
    g = (
        pred.with_columns(((pl.col(a) - pl.col("em_delta")).abs() - (pl.col(b) - pl.col("em_delta")).abs()).alias("d"))
        .group_by(cluster)
        .agg(pl.col("d").sum(), pl.len().alias("n"))
        .sort(cluster)
    )
    d, n = g["d"].to_numpy(), g["n"].to_numpy()
    pick = np.random.default_rng(SEED).integers(0, len(d), size=(REPS, len(d)))
    boot = d[pick].sum(1) / n[pick].sum(1)
    return float(d.sum() / n.sum()), float(np.quantile(boot, 0.025)), float(np.quantile(boot, 0.975))


def season_test(pred: pl.DataFrame, a: str, b: str) -> tuple[float, float, float]:
    """95% t interval on the season means of |error a| - |error b|, and the exact two-sided sign-flip p."""
    gap = (pl.col(a) - pl.col("em_delta")).abs() - (pl.col(b) - pl.col("em_delta")).abs()
    d = pred.group_by("season").agg(gap.mean().alias("d")).sort("season")["d"].to_numpy()
    half = stats.t.ppf(0.975, len(d) - 1) * d.std(ddof=1) / np.sqrt(len(d))
    flips = np.array(list(itertools.product([1, -1], repeat=len(d)))) @ d
    p = float(np.mean(np.abs(flips) >= abs(d.sum()) - 1e-12))
    return float(d.mean() - half), float(d.mean() + half), p


def report(pred: pl.DataFrame, label: str) -> None:
    """Print MAE, correlation and the paired intervals for one slice."""
    y = pred["em_delta"].to_numpy()
    print(f"\n{label}: n={pred.height}, seasons={pred['season'].n_unique()}, sd(change)={y.std():.2f}")
    for name in ("zero", *FORECASTS):
        p = pred[name].to_numpy()
        corr = float(np.corrcoef(p, y)[0, 1]) if p.std() > 0 else float("nan")
        print(f"  {name:9s} MAE {np.abs(p - y).mean():.3f}  r {corr:+.3f}")
    for a, b in (
        ("model", "revert"),
        ("model", "zero"),
        ("net_only", "zero"),
        ("revert", "zero"),
        ("counted", "model"),
    ):
        for cluster in ("season", "team_id"):
            diff, lo, hi = paired_ci(pred, a, b, cluster)
            print(f"  {a} - {b} by {cluster:7s} {diff:+.3f} [{lo:+.3f}, {hi:+.3f}]")
        lo, hi, p_flip = season_test(pred, a, b)
        print(f"  {a} - {b} season t [{lo:+.3f}, {hi:+.3f}], sign-flip p {p_flip:.4f}")


def played_early(seasons: list[int], league: str, games: int) -> pl.DataFrame:
    """Players with minutes in one of their team's first ``games`` games of a season."""
    load = load_wbb_player_boxscore if league == "womens" else load_mbb_player_boxscore
    cols = ["athlete_id", "team_id", "season", "minutes", "game_date"]
    rows = _played_rows(pl.concat([load([s]).select(cols) for s in seasons], how="diagonal_relaxed"))
    order = pl.col("game_date").cast(pl.Utf8).rank("dense").over("season", "team_id")
    return rows.filter(order <= games).select("season", "team_id", "player_id").unique()


def flat_player_seasons(full):  # type: ignore[no-untyped-def]
    """``impact._player_seasons`` with each box BPM replaced by the team's adjusted margin / 5."""

    def _flat(seasons: list[int], league: str) -> pl.DataFrame:
        rows = full(seasons, league).join(
            impact._team_strength(seasons, league), on=["season", "team_id"], how="left", validate="m:1"
        )
        share = 5.0 * pl.col("min") / pl.col("min").sum().over("season", "team_id")
        replacement = impact.REPLACEMENT_LEVEL["wbb" if league == "womens" else "mbb"]
        flat = (pl.col("adj_em").fill_null(0.0) / 5.0).alias("box_bpm")
        return rows.with_columns(flat, ((flat - replacement) * share).alias("talent_points")).drop("adj_em")

    return _flat


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--flat", action="store_true")
    ap.add_argument("--early-games", type=int, default=0)
    ap.add_argument("--out", type=Path)
    args = ap.parse_args()
    if args.flat:
        impact._player_seasons = flat_player_seasons(impact._player_seasons)
    for league, targets in TARGETS.items():
        first = max(min(targets) - impact._TRAIN_SEASONS, impact._FIRST_SEASON[league] + 1)
        seasons = list(range(first, max(targets) + 1))
        if args.early_games:
            early = played_early(seasons, league, args.early_games)
            full = impact._moves

            def _early_moves(played, s, full=full, early=early):  # type: ignore[no-untyped-def]
                m = full(played, s)
                arrived = m.filter(pl.col("direction") == "in").join(early, on=["season", "team_id", "player_id"])
                return m.join(arrived.select("season", "player_id").unique(), on=["season", "player_id"], how="semi")

            impact._moves = _early_moves
        labeled = impact._labeled(seasons, league)
        if args.early_games:
            impact._moves = full
        pred = predictions(labeled, targets)
        if args.out:
            pred.write_parquet(args.out / f"{league}_predictions.parquet")
        report(pred, f"{league} {min(targets)}-{max(targets)}")
        if league == "mens":
            report(pred.filter(pl.col("season") <= 2021), "mens 2012-2021 (sit-out year)")
            report(pred.filter(pl.col("season") >= 2022), "mens 2022-2026 (immediate eligibility)")
        for s in targets:
            p = pred.filter(pl.col("season") == s)
            y = pl.col("em_delta")
            row = p.select(*[(pl.col(c) - y).abs().mean().alias(c) for c in ("zero", "revert", "model")]).row(0)
            print(f"  {s}: zero {row[0]:.3f} revert {row[1]:.3f} model {row[2]:.3f}")
        for s in (min(targets), max(targets)):
            train = labeled.filter(pl.col("season").is_between(s - impact._TRAIN_SEASONS, s - 1)).drop_nulls(
                ["prior_adj_em", "em_delta"]
            )
            beta = impact.ridge_fit(train.select(impact._FEATURES).to_numpy(), train["em_delta"].to_numpy(), 1.0)
            print(f"  slopes behind {s}: prior_adj_em {beta[1]:+.3f}, net_transfer_talent {beta[2]:+.3f}")


if __name__ == "__main__":
    main()
