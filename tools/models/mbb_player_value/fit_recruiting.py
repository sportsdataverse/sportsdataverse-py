"""Fit recruiting -> freshman production ridge (model 3 of the spine).

Label = realized freshman-season box_bpm (from the shipped ``mbb_box_bpm``);
features = pre-arrival recruiting composite + log(national rank) -- both
known before the player ever suits up, so the as-of boundary holds by
construction (assert: no production column enters X). LOSO = leave-one-class-
out over the two captured classes (2024 -> season 2025, 2025 -> season 2026).

The recruit->player join is by (normalized name, team_id, season): the
recruiting API's athlete id is NOT the college boxscore athlete id.

Run python -m tools.models.mbb_player_value.fit_recruiting OUTPUT (PRED_LEAGUE=womens for WBB).
"""

from __future__ import annotations

import os
import re
from pathlib import Path

import numpy as np
import polars as pl

from sportsdataverse.mbb.mbb_player_value_constants import (
    get_player_value_constants,
    ridge_fit,
    spearman_corr,
)

from tools.models.mbb_player_value.candidate import save_artifact

LEAGUE = os.environ.get("PRED_LEAGUE", "mens")
FIX = (
    Path(__file__).resolve().parents[3]
    / "tests"
    / "fixtures"
    / ("wbb_player_value" if LEAGUE == "womens" else "mbb_player_value")
)
MIN_MINUTES = 150.0  # realized label needs a real freshman sample
FEATURES = ["composite", "log_rank", "height_in"]
LAM = 10.0  # 2 features, ~150 rows; light shrinkage


def _norm(s: str) -> str:
    return re.sub(r"\s+", " ", re.sub(r"[^a-z ]", "", s.lower())).strip()


def main() -> None:
    from sportsdataverse.mbb.mbb_box_bpm import mbb_box_bpm

    recruits = pl.read_parquet(FIX / "recruits_2025_2026.parquet")
    seasons = sorted(recruits.get_column("season").unique().to_list())
    consts = get_player_value_constants(LEAGUE)
    # model domain = GRADED recruits: ungraded rows carry a bogus rank and
    # would enter as constant-X noise after imputation -- exclude them
    recruits = recruits.filter(pl.col("composite").is_not_null())
    recruits = recruits.with_columns(
        pl.col("height_in").fill_null(pl.col("height_in").median().over("season")),
        pl.col("rank_nat").cast(pl.Float64).fill_null(float(consts.bubble_recruit_rank)).log().alias("log_rank"),
        pl.col("player").map_elements(_norm, return_dtype=pl.Utf8).alias("player_norm"),
    )

    bpm = mbb_box_bpm(seasons, league=LEAGUE).filter(pl.col("min") >= MIN_MINUTES)
    bpm = bpm.with_columns(pl.col("player").map_elements(_norm, return_dtype=pl.Utf8).alias("player_norm"))
    assert recruits.schema["team_id"] == bpm.schema["team_id"] == pl.Utf8
    j = recruits.join(
        bpm.select("player_norm", "team_id", "season", "box_bpm"),
        on=["player_norm", "team_id", "season"],
        how="inner",
    )
    # name-only fallback for recruits whose school ref was missing/changed
    unmatched = recruits.join(j.select("player_norm", "season").unique(), on=["player_norm", "season"], how="anti")
    fb = unmatched.drop("team_id").join(
        bpm.select("player_norm", "season", "box_bpm", "team_id").unique(subset=["player_norm", "season"], keep="none"),
        on=["player_norm", "season"],
        how="inner",
    )
    j = pl.concat([j.select(fb.columns), fb], how="vertical_relaxed")
    print(f"recruits: {recruits.height} | matched to freshman box_bpm: {j.height}")
    assert set(FEATURES).isdisjoint({"box_bpm"}), "as-of: production must not enter X"

    X = j.select(FEATURES).to_numpy()
    y = j.get_column("box_bpm").to_numpy()
    held = []
    for s in seasons:
        tr = (j.get_column("season") != s).to_numpy()
        te = ~tr
        if tr.sum() < 20 or te.sum() < 20:
            continue
        b = ridge_fit(X[tr], y[tr], LAM)
        pred = np.hstack([np.ones((te.sum(), 1)), X[te]]) @ b
        r = spearman_corr(pred, y[te])
        held.append(r)
        print(f"held-out class -> season {s}: n={te.sum()} spearman={r:.4f}")
    print(f"LOSO mean spearman: {float(np.mean(held)):.4f}")

    beta = ridge_fit(X, y, LAM)
    prefix = consts.bundle_prefix
    save_artifact(
        f"{prefix}_recruiting",
        {
            "league": LEAGUE,
            "feature_cols": FEATURES,
            "coef": beta.tolist(),
            "lambda": LAM,
            "bubble_rank": consts.bubble_recruit_rank,
            "min_minutes": MIN_MINUTES,
            "train_seasons": seasons,
            "loso_spearman": [float(r) for r in held],
            "provenance": {"script": "tools/models/mbb_player_value/fit_recruiting.py", "original_fit": "2026-07-07"},
        },
    )
    print(f"wrote {prefix}_recruiting.json")


if __name__ == "__main__":
    main()
