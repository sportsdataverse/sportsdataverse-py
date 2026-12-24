"""Fit archetype KMeans centers (model 2 of the player-value spine).

Includes `pos_score` from the ROSTER position (G=0 /
F=0.5 / C=1 -- the `mbb_positions.pos_class_to_score` path needs
lineup-derived stats unavailable in the 2025+ era scope; after z-scoring the
roster ordinal is monotone-equivalent). k picked by silhouette (sampled),
center labels hand-assigned after inspecting the printed signatures.

Run python -m tools.models.mbb_player_value.fit_archetypes OUTPUT (PRED_LEAGUE=womens for WBB).
"""

from __future__ import annotations

import os

import numpy as np
import polars as pl

from sportsdataverse.mbb.mbb_player_value_constants import (
    aggregate_player_seasons,
    get_player_value_constants,
    kmeans_fit,
    player_per100_features,
)

from tools.models.mbb_player_value.candidate import save_artifact

LEAGUE = os.environ.get("PRED_LEAGUE", "mens")
SEASONS = [2025, 2026]
MIN_MINUTES = 300.0  # archetypes describe rotation players

FEATURES = [
    "usage",
    "rim_share",
    "mid_share",
    "three_share",
    "ftr",
    "ast_pct",
    "oreb_pct",
    "dreb_pct",
    "blk_pct",
    "pos_score",
]

# hand-assigned after inspecting the k=? center signatures (empty on first run)
LABELS: dict[int, list[str]] = {
    # k=6, seed=0, 2025+2026 (assigned 2026-07-07 from the printed signatures:
    # (deterministic row order): 0 stretch F (three+oreb, Karaban); 1 rim-finishing
    # big (rim+oreb+ftr, Ingraham); 2 three-heavy low-usage guard (Proctor);
    # 3 low-usage rim/blk C (Bandaogo); 4 high-usage mid-heavy guard (Mincey);
    # 5 ast-dominant guard (Boozer)
    6: [
        "stretch forward",
        "play-finishing big",
        "spot-up shooter",
        "rim protector",
        "shot creator",
        "lead guard",
    ],
    # womens k=8, seed=0, 2025+2026 (2026-07-07): 0 low-usage wing (three+oreb);
    # 1 mid-heavy big (mid +1.61, F/C); 2 rim big (rim +1.68, oreb); 3 three-
    # heavy low-usage guard (dreb, no oreb); 4 high-usage mid guard; 5 ast-
    # dominant guard; 6 rim-attacking guard (usage + rim, pos G); 7 blk +3.96 C
    8: [
        "role-playing wing",
        "midrange big",
        "play-finishing big",
        "spot-up shooter",
        "shot creator",
        "lead guard",
        "slashing guard",
        "rim protector",
    ],
}


def _silhouette(X: np.ndarray, labels: np.ndarray, sample: int = 3000, seed: int = 0) -> float:
    rng = np.random.default_rng(seed)
    idx = rng.choice(len(X), min(sample, len(X)), replace=False)
    Xs, ls = X[idx], labels[idx]
    d = np.sqrt(((Xs[:, None, :] - Xs[None, :, :]) ** 2).sum(-1))
    sil = []
    for i in range(len(Xs)):
        same = ls == ls[i]
        same[i] = False
        if not same.any():
            continue
        a = d[i, same].mean()
        b = min(d[i, ls == c].mean() for c in np.unique(ls) if c != ls[i])
        sil.append((b - a) / max(a, b))
    return float(np.mean(sil))


def main() -> None:
    agg = aggregate_player_seasons(SEASONS, league=LEAGUE)
    # polars group_by output order is non-deterministic -- sort so the seeded
    # kmeans init (row-index draws) and thus the CENTER ORDER is reproducible
    feats = player_per100_features(agg).filter(pl.col("min") >= MIN_MINUTES).sort("player_id", "season", "team_id")
    feats = feats.join(
        agg.select("player_id", "season", "team_id", "position", "player"),
        on=["player_id", "season", "team_id"],
        how="left",
    )
    feats = feats.with_columns(
        pl.when(pl.col("position").fill_null("").str.contains("(?i)C"))
        .then(1.0)
        .when(pl.col("position").fill_null("").str.contains("(?i)F"))
        .then(0.5)
        .otherwise(0.0)
        .alias("pos_score")
    )
    mu = {c: float(feats[c].mean()) for c in FEATURES}
    sd = {c: max(float(feats[c].std()), 1e-9) for c in FEATURES}
    Z = feats.select([((pl.col(c) - mu[c]) / sd[c]).alias(c) for c in FEATURES]).to_numpy()
    print(f"players: {len(Z)}")

    results = {}
    for k in range(6, 11):
        centers, labels = kmeans_fit(Z, k=k, seed=0)
        s = _silhouette(Z, labels)
        results[k] = (s, centers, labels)
        print(f"k={k} silhouette={s:.4f}")
    k_best = max(results, key=lambda k: results[k][0])
    print(f"chosen k={k_best}")
    s, centers, labels = results[k_best]

    names = feats.get_column("player").to_list() if "player" in feats.columns else [""] * len(Z)
    for j in range(k_best):
        c = centers[j]
        sig = ", ".join(f"{f}={v:+.2f}" for f, v in zip(FEATURES, c, strict=True))
        members = np.where(labels == j)[0]
        near = members[np.argsort(((Z[members] - c) ** 2).sum(1))[:5]]
        exemplars = ", ".join(names[i] for i in near)
        print(f"  center {j} (n={len(members)}): {sig}\n    exemplars: {exemplars}")

    label_list = LABELS.get(k_best) if k_best == (8 if LEAGUE == "womens" else 6) else None
    if label_list is None:
        raise ValueError("Inspect new center signatures before assigning labels")
    prefix = get_player_value_constants(LEAGUE).bundle_prefix
    save_artifact(
        f"{prefix}_archetypes",
        {
            "league": LEAGUE,
            "feature_cols": FEATURES,
            "feature_mean": mu,
            "feature_sd": sd,
            "centers": centers.tolist(),
            "labels": label_list,
            "k": k_best,
            "seed": 0,
            "min_minutes": MIN_MINUTES,
            "train_seasons": SEASONS,
            "provenance": {"script": "tools/models/mbb_player_value/fit_archetypes.py", "original_fit": "2026-07-07"},
        },
    )
    print(f"wrote {prefix}_archetypes.json")


if __name__ == "__main__":
    main()
