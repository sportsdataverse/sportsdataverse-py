"""Fit transfer projection ridge (model 4 of the spine).

Cohort = roster discontinuity 2025 -> 2026 (the only transition in the data
era). Label = post-move box_bpm; features = pre-move box_bpm (+ optionally
destination context added if the gate fails). As-of: nothing from the
destination season enters X -- the destination-team rating used (if any) is
its PRIOR-season rating.

Held-out eval: with a single transition LOSO-by-season is impossible, so the
gate uses a deterministic 50/50 player split (seeded hash). Gates:
MAE(proj, realized) < MAE(pre, realized) and spearman >= 0.55.

Run python -m tools.models.mbb_player_value.fit_transfer OUTPUT (PRED_LEAGUE=womens for WBB).
"""

from __future__ import annotations

import os

import numpy as np
import polars as pl

from sportsdataverse.mbb.mbb_box_bpm import mbb_box_bpm
from sportsdataverse.mbb.mbb_player_value_constants import (
    get_player_value_constants,
    mae,
    ridge_fit,
    spearman_corr,
)
from sportsdataverse.mbb.mbb_transfer_projection import transfer_cohort

from tools.models.mbb_player_value.candidate import save_artifact

LEAGUE = os.environ.get("PRED_LEAGUE", "mens")
FROM_SEASON, TO_SEASON = 2025, 2026
MIN_MINUTES = 150.0
FEATURES = ["pre_box_bpm"]
LAM = 30.0


def main() -> None:
    # cohort from BOXSCORE discontinuity (roster release under-reports ~70x)
    bpm = mbb_box_bpm([FROM_SEASON, TO_SEASON], league=LEAGUE).filter(pl.col("min") >= MIN_MINUTES)
    cohort = transfer_cohort(bpm.select("player_id", "team_id", "season"))
    print(f"transfer cohort {FROM_SEASON}->{TO_SEASON}: {cohort.height}")
    pre = bpm.filter(pl.col("season") == FROM_SEASON).select(
        "player_id", pl.col("team_id").alias("from_team_id"), pl.col("box_bpm").alias("pre_box_bpm")
    )
    post = bpm.filter(pl.col("season") == TO_SEASON).select(
        "player_id", pl.col("team_id").alias("to_team_id"), pl.col("box_bpm").alias("post_box_bpm")
    )
    assert cohort.schema["player_id"] == pre.schema["player_id"] == post.schema["player_id"] == pl.Utf8
    j = cohort.join(pre, on=["player_id", "from_team_id"], how="inner").join(
        post, on=["player_id", "to_team_id"], how="inner"
    )
    print(f"with qualifying pre AND post samples: {j.height}")

    X = j.select(FEATURES).to_numpy()
    y = j.get_column("post_box_bpm").to_numpy()
    # deterministic 50/50 player split (hash of player_id), seeded
    import hashlib

    ids = j.get_column("player_id").to_list()
    te = np.array([int(hashlib.md5(pid.encode(), usedforsecurity=False).hexdigest(), 16) % 2 == 0 for pid in ids])
    tr = ~te
    b = ridge_fit(X[tr], y[tr], LAM)
    pred = np.hstack([np.ones((te.sum(), 1)), X[te]]) @ b
    m_proj = mae(pred, y[te])
    m_base = mae(X[te][:, 0], y[te])  # naive post = pre
    r = spearman_corr(pred, y[te])
    print(f"held-out n={te.sum()}: MAE(proj)={m_proj:.3f} MAE(pre baseline)={m_base:.3f} spearman={r:.4f}")

    beta = ridge_fit(X, y, LAM)
    prefix = get_player_value_constants(LEAGUE).bundle_prefix
    save_artifact(
        f"{prefix}_transfer",
        {
            "league": LEAGUE,
            "feature_cols": FEATURES,
            "coef": beta.tolist(),
            "lambda": LAM,
            "min_minutes": MIN_MINUTES,
            "provenance": {"script": "tools/models/mbb_player_value/fit_transfer.py", "original_fit": "2026-07-07"},
            "train_to_seasons": [TO_SEASON],
            "holdout": {"n": int(te.sum()), "mae_proj": m_proj, "mae_pre_baseline": m_base, "spearman": r},
        },
    )
    print(f"wrote {prefix}_transfer.json")


if __name__ == "__main__":
    main()
