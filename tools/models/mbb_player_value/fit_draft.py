"""Fit draft projection heads (model 5 of the spine): prob + pick + tiers.

Universe = qualifying player-seasons (min >= 150) in seasons 2025/2026;
label ``drafted`` = name-matched to the NBA draft immediately following that
college season (draft year == season). As-of: only that college season's
production + pre-arrival recruiting features enter X.

Heads: draft_prob = L2 logistic; projected_pick = ridge on realized overall
pick (drafted only); tier_edges bucket pick -> pro_tier. LOSO over the two
draft classes; both heads must beat a recruit-rank-only logistic baseline.

Run python -m tools.models.mbb_player_value.fit_draft OUTPUT (PRED_LEAGUE=womens for WBB).
"""

from __future__ import annotations

import os
import re
from pathlib import Path

import numpy as np
import polars as pl

from sportsdataverse.mbb.mbb_archetypes import mbb_archetypes
from sportsdataverse.mbb.mbb_box_bpm import mbb_box_bpm
from sportsdataverse.mbb.mbb_player_value_constants import (
    get_player_value_constants,
    load_artifact,
    logistic_fit,
    ridge_fit,
    roc_auc,
    spearman_corr,
)

from tools.models.mbb_player_value.candidate import save_artifact

LEAGUE = os.environ.get("PRED_LEAGUE", "mens")
W = LEAGUE == "womens"
FIX = (
    Path(__file__).resolve().parents[3]
    / "tests"
    / "fixtures"
    / ("wbb_player_value" if LEAGUE == "womens" else "mbb_player_value")
)
SEASONS = [2025, 2026]
MIN_MINUTES = 150.0
LAM_PROB, LAM_PICK = 3.0, 30.0
if LEAGUE == "womens":  # WNBA: 3 rounds x 13
    TIER_EDGES = [4.5, 13.5, 26.5]
    TIER_LABELS = ["lottery", "first round", "second round", "third round"]
else:
    TIER_EDGES = [14.5, 30.5, 45.5]  # lottery / first round / early second / late second
    TIER_LABELS = ["lottery", "first round", "early second", "late second"]


def _norm(s: str) -> str:
    return re.sub(r"\s+", " ", re.sub(r"[^a-z ]", "", s.lower())).strip()


def main() -> None:
    consts = get_player_value_constants(LEAGUE)
    bpm = mbb_box_bpm(SEASONS, league=LEAGUE).filter(pl.col("min") >= MIN_MINUTES)
    arch = mbb_archetypes(SEASONS, league=LEAGUE).select("player_id", "season", "team_id", "archetype")
    uni = bpm.join(arch, on=["player_id", "season", "team_id"], how="left").with_columns(
        pl.col("player").map_elements(_norm, return_dtype=pl.Utf8).alias("_pn")
    )
    if W:
        # WNBA eligibility makes the class nearly senior-constant and roster
        # height is unavailable for departed players -- the women's upside
        # proxies are program strength + position instead
        from sportsdataverse.mbb.mbb_player_value_constants import aggregate_player_seasons
        from sportsdataverse.mbb.mbb_team_ratings import mbb_team_ratings

        rat = mbb_team_ratings(SEASONS, league=LEAGUE).filter(pl.col("games") >= 10)
        net = rat.with_columns(
            (
                (pl.col("adj_o") - pl.col("adj_o").mean().over("season"))
                - (pl.col("adj_d") - pl.col("adj_d").mean().over("season"))
            ).alias("team_net")
        ).select("season", "team_id", "team_net")
        agg_pos = aggregate_player_seasons(SEASONS, league=LEAGUE).select("player_id", "season", "team_id", "position")
        uni = uni.join(net, on=["season", "team_id"], how="left").join(
            agg_pos, on=["player_id", "season", "team_id"], how="left"
        )

    recruits = pl.read_parquet(FIX / "recruits_2025_2026.parquet").with_columns(
        pl.col("player").map_elements(_norm, return_dtype=pl.Utf8).alias("_pn")
    )
    recruits = recruits.with_columns(
        pl.when(pl.col("composite").is_null()).then(None).otherwise(pl.col("rank_nat")).alias("rank_nat")
    )
    # recruiting features by player NAME (any class year <= season)
    rec_feats = recruits.group_by("_pn").agg(
        pl.col("composite").max().alias("composite"),
        pl.col("rank_nat").min().alias("rank_nat"),
        pl.col("recruiting_class").min().alias("recruiting_class"),
    )
    uni = uni.join(rec_feats, on="_pn", how="left")

    # upside proxies the runtime can assemble offline: class + height from
    # the rosters release (pick order prices youth + size, not production)
    rosters = (
        pl.read_parquet(FIX / "rosters_2025_2026.parquet")
        .select(pl.col("player_id").cast(pl.Utf8), pl.col("season").cast(pl.Int64), "class", "height_in")
        .unique(subset=["player_id", "season"], keep="first")
    )
    uni = uni.join(rosters, on=["player_id", "season"], how="left")

    draft = pl.read_parquet(FIX / "draft_2025_2026.parquet").with_columns(
        pl.col("player").map_elements(_norm, return_dtype=pl.Utf8).alias("_pn")
    )
    uni = uni.join(
        draft.select("_pn", pl.col("draft_year").alias("season"), pl.col("overall").alias("pick_overall")),
        on=["_pn", "season"],
        how="left",
    ).with_columns(pl.col("pick_overall").is_not_null().alias("drafted"))
    n_drafted = uni.filter(pl.col("drafted") == True).height  # noqa: E712
    print(f"universe: {uni.height} | drafted matched: {n_drafted} / {draft.height} draft picks")

    med_comp = float(uni.get_column("composite").median() or 75.0)
    arts = load_artifact(f"{consts.bundle_prefix}_archetypes")
    labels = list(arts["labels"])
    # model features are RUNTIME-ASSEMBLABLE production only; recruiting
    # inputs stay in the baseline (resolving them live = hundreds of HTTP
    # calls per invocation + train/serve skew)
    feats = uni.with_columns(
        pl.col("composite").fill_null(med_comp),
        pl.col("rank_nat").cast(pl.Float64).fill_null(float(consts.bubble_recruit_rank)).log().alias("log_rank"),
        *(
            [
                pl.col("team_net").fill_null(0.0),
                pl.when(pl.col("position").fill_null("").str.contains("(?i)C"))
                .then(1.0)
                .when(pl.col("position").fill_null("").str.contains("(?i)F"))
                .then(0.5)
                .otherwise(0.0)
                .alias("pos_score"),
            ]
            if W
            else []
        ),
        # class from the recruiting class year when known (the roster release
        # drops departed players -- exactly the drafted ones), roster fallback
        pl.when(pl.col("recruiting_class").is_not_null())
        .then((pl.col("season") - pl.col("recruiting_class")) == 1)
        .otherwise(pl.col("class").fill_null("") == "Freshman")
        .cast(pl.Float64)
        .alias("is_fr"),
        pl.when(pl.col("recruiting_class").is_not_null())
        .then((pl.col("season") - pl.col("recruiting_class")) == 2)
        .otherwise(pl.col("class").fill_null("") == "Sophomore")
        .cast(pl.Float64)
        .alias("is_so"),
        pl.col("height_in").fill_null(pl.col("height_in").median()),
        *[
            (pl.col("archetype").fill_null("") == lab).cast(pl.Float64).alias(f"arch_{i}")
            for i, lab in enumerate(labels[:-1])  # drop last dummy (collinearity)
        ],
    )
    if W:
        FEATURES = ["box_bpm", "box_obpm", "box_dbpm", "min", "team_net", "pos_score"]
    else:
        FEATURES = ["box_bpm", "box_obpm", "box_dbpm", "min", "is_fr", "is_so", "height_in"] + [
            f"arch_{i}" for i in range(len(labels) - 1)
        ]
    X = feats.select(FEATURES).to_numpy()
    # standardize for the logistic head (stored in artifact)
    mu, sd = X.mean(0), np.maximum(X.std(0), 1e-9)
    Z = (X - mu) / sd
    y = feats.get_column("drafted").cast(pl.Int64).to_numpy()
    picks = feats.get_column("pick_overall").to_numpy()
    seasons_arr = feats.get_column("season").to_numpy()
    B_FEATURES = ["composite", "log_rank"]
    Xb = feats.select(B_FEATURES).to_numpy()
    Zb = (Xb - Xb.mean(0)) / np.maximum(Xb.std(0), 1e-9)

    for s in SEASONS:
        tr, te = seasons_arr != s, seasons_arr == s
        bh = logistic_fit(Z[tr], y[tr], LAM_PROB)
        p = 1 / (1 + np.exp(-(np.hstack([np.ones((te.sum(), 1)), Z[te]]) @ bh)))
        auc = roc_auc(y[te], p)
        bb = logistic_fit(Zb[tr], y[tr], LAM_PROB)
        pb = 1 / (1 + np.exp(-(np.hstack([np.ones((te.sum(), 1)), Zb[te]]) @ bb)))
        auc_b = roc_auc(y[te], pb)
        dr_tr = (y == 1) & tr
        dr_te = (y == 1) & te
        # log target: compresses the second-round tail so the ridge spends
        # its resolution at the top of the board (LOSO: .58 -> .65 mean)
        bp = ridge_fit(Z[dr_tr], np.log(picks[dr_tr].astype(float)), LAM_PICK)
        pred_pick = np.hstack([np.ones((dr_te.sum(), 1)), Z[dr_te]]) @ bp
        r_pick = spearman_corr(pred_pick, picks[dr_te].astype(float))
        bpb = ridge_fit(Zb[dr_tr], picks[dr_tr].astype(float), LAM_PICK)
        # The historical WBB recruiting baseline predicts the same pick for
        # every player in a fold. There is no ranking to correlate in that case.
        base_pick = np.hstack([np.ones((dr_te.sum(), 1)), Zb[dr_te]]) @ bpb
        r_pick_b = (
            f"{spearman_corr(base_pick, picks[dr_te].astype(float)):.4f}"
            if np.ptp(base_pick)
            else "undefined (constant)"
        )
        print(
            f"held-out {s}: AUC={auc:.4f} (baseline {auc_b:.4f}) | "
            f"pick spearman={r_pick:.4f} (baseline {r_pick_b}) n_drafted={int(dr_te.sum())}"
        )

    prob_coef = logistic_fit(Z, y, LAM_PROB)
    pick_coef = ridge_fit(Z[y == 1], np.log(picks[y == 1].astype(float)), LAM_PICK)
    save_artifact(
        f"{consts.bundle_prefix}_draft",
        {
            "league": LEAGUE,
            "feature_cols": FEATURES,
            "feature_mean": mu.tolist(),
            "feature_sd": sd.tolist(),
            "archetype_labels": labels,
            "prob_coef": prob_coef.tolist(),
            "pick_coef": pick_coef.tolist(),
            "pick_log_target": True,
            "lambda_prob": LAM_PROB,
            "lambda_pick": LAM_PICK,
            "tier_edges": TIER_EDGES,
            "tier_labels": TIER_LABELS,
            "bubble_rank": consts.bubble_recruit_rank,
            "median_composite": med_comp,
            "min_minutes": MIN_MINUTES,
            "train_seasons": SEASONS,
            "provenance": {"script": "tools/models/mbb_player_value/fit_draft.py", "original_fit": "2026-07-07"},
        },
    )
    print(f"wrote {consts.bundle_prefix}_draft.json")


if __name__ == "__main__":
    main()
