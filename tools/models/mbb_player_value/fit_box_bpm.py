"""Fit box-BPM: game-level team regression (minutes-based APM, lineup-free).

Historical design (2026-07-07): no lineup data -> published-BPM-style team
constraint. Identification upgrade over the season-level version: regress
GAME-level opponent-adjusted team efficiency on the game's minutes-weighted
player feature aggregate (~24k team-games across 2025-2026). Within-team
player weights are identified by game-to-game rotation variation -- the
statistical content of a minutes-weighted APM without stint data.

Model (offense; defense mirrors):
    y_o(game) = team_pts_per100 - (opp_season_adj_d - league_mean_d), centered
    y_o(game) ~ 5 * zbar(game) . beta_o
where zbar is the game-minutes-weighted mean of STANDARDIZED player SEASON
features (season skill, game exposure). Player raw score = z_i . beta; the
runtime scorer applies the BPM team-sum adjustment against the season team
ratings.

Run python -m tools.models.mbb_player_value.fit_box_bpm OUTPUT (PRED_LEAGUE=womens for WBB).
"""

from __future__ import annotations

import os

import numpy as np
import polars as pl

from sportsdataverse.mbb.mbb_player_value_constants import (
    aggregate_player_seasons,
    get_player_value_constants,
    player_per100_features,
    ridge_cv_lambda,
    ridge_fit,
    spearman_corr,
)
from sportsdataverse.mbb.mbb_team_ratings import mbb_team_ratings

from tools.models.mbb_player_value.candidate import save_artifact

LEAGUE = os.environ.get("PRED_LEAGUE", "mens")
SEASONS = [2025, 2026]
MIN_MINUTES = 150.0  # season floor for a player to enter the fit universe

FEATURES = [
    "usage",
    "ts_pct",
    "efg_pct",
    "ast_pct",
    "tov_pct",
    "oreb_pct",
    "dreb_pct",
    "blk_pct",
    "stl_pct",
    "ftr",
    "rim_share",
    "mid_share",
    "three_share",
    "pts_per100",
    "reb_per100",
    "ast_per100",
]

_GAME_COLS = [
    "game_id",
    "season",
    "team_id",
    "athlete_id",
    "minutes",
    "points",
    "field_goals_attempted",
    "free_throws_attempted",
    "offensive_rebounds",
    "turnovers",
]


def _load_game_box() -> pl.DataFrame:
    if LEAGUE == "womens":
        from sportsdataverse.wbb.wbb_loaders import load_wbb_player_boxscore as loader
    else:
        from sportsdataverse.mbb.mbb_loaders import load_mbb_player_boxscore as loader
    frames = []
    for season in SEASONS:
        df = loader([season])
        frames.append(df.select([c for c in _GAME_COLS if c in df.columns]))
    return pl.concat(frames, how="diagonal_relaxed").with_columns(
        pl.col("athlete_id").cast(pl.Int64, strict=False).cast(pl.Utf8).alias("player_id"),
        pl.col("team_id").cast(pl.Int64, strict=False).cast(pl.Utf8),
        pl.col("season").cast(pl.Int64),
    )


def main() -> None:
    agg = aggregate_player_seasons(SEASONS, league=LEAGUE)
    feats = player_per100_features(agg).filter(pl.col("min") >= MIN_MINUTES)
    mu = {c: float(feats[c].mean()) for c in FEATURES}
    sd = {c: max(float(feats[c].std()), 1e-9) for c in FEATURES}
    z = feats.with_columns([((pl.col(c) - mu[c]) / sd[c]).alias(c) for c in FEATURES]).select(
        "player_id", "season", "team_id", *FEATURES
    )

    ratings = (
        mbb_team_ratings(SEASONS, league=LEAGUE)
        .filter(pl.col("games") >= 10)
        .select("season", "team_id", "adj_o", "adj_d")
    )
    means = ratings.group_by("season").agg(pl.col("adj_d").mean().alias("mean_d"))

    pbox = _load_game_box()
    team_games = pbox.group_by("game_id", "season", "team_id").agg(
        pl.col("points").cast(pl.Float64).sum().alias("pts"),
        (
            pl.col("field_goals_attempted").cast(pl.Float64).sum()
            - pl.col("offensive_rebounds").cast(pl.Float64).sum()
            + pl.col("turnovers").cast(pl.Float64).sum()
            + 0.44 * pl.col("free_throws_attempted").cast(pl.Float64).sum()
        ).alias("poss"),
    )
    opp = team_games.select("game_id", pl.col("team_id").alias("opp_team_id"), pl.col("poss").alias("opp_poss"))
    team_games = (
        team_games.join(opp, on="game_id")
        .filter(pl.col("team_id") != pl.col("opp_team_id"))
        .with_columns(((pl.col("poss") + pl.col("opp_poss")) / 2).alias("game_poss"))
        .filter(pl.col("game_poss") > 40)
    )

    gbar = (
        pbox.filter(pl.col("minutes").is_not_null() & (pl.col("minutes") > 0))
        .join(z, on=["player_id", "season", "team_id"], how="inner")
        .with_columns((pl.col("minutes") / pl.col("minutes").sum().over("game_id", "team_id")).alias("_w"))
        .group_by("game_id", "season", "team_id")
        .agg(
            *[(5.0 * pl.col(c) * pl.col("_w")).sum().alias(c) for c in FEATURES],
            pl.col("minutes").sum().alias("gmin"),
        )
        .filter(pl.col("gmin") >= 150)  # sparse box coverage -> unreliable weights
    )

    games = (
        team_games.join(gbar, on=["game_id", "season", "team_id"], how="inner")
        .join(
            ratings.select("season", pl.col("team_id").alias("opp_team_id"), pl.col("adj_d").alias("opp_adj_d")),
            on=["season", "opp_team_id"],
            how="inner",
        )
        .join(means, on="season")
        .with_columns(
            (100.0 * pl.col("pts") / pl.col("game_poss") - (pl.col("opp_adj_d") - pl.col("mean_d"))).alias("y_o_raw")
        )
        .with_columns((pl.col("y_o_raw") - pl.col("y_o_raw").mean().over("season")).alias("y_o"))
    )
    # defense: this team's y_d is the OPPONENT's adjusted offensive game, sign-flipped
    opp_off = games.select("game_id", pl.col("team_id").alias("opp_team_id"), pl.col("y_o").alias("_opp_y_o"))
    games = games.join(opp_off, on=["game_id", "opp_team_id"], how="inner").with_columns(
        (-pl.col("_opp_y_o")).alias("y_d")
    )
    print(f"game rows: {games.height} | players in universe: {feats.height}")

    X = games.select(FEATURES).to_numpy()
    seasons_arr = games.get_column("season").to_numpy()
    lams = [3.0, 10.0, 30.0, 100.0, 300.0, 1000.0]
    lam_o = ridge_cv_lambda(X, games.get_column("y_o").to_numpy(), seasons_arr, lams)
    lam_d = ridge_cv_lambda(X, games.get_column("y_d").to_numpy(), seasons_arr, lams)
    beta_o = ridge_fit(X, games.get_column("y_o").to_numpy(), lam_o)
    beta_d = ridge_fit(X, games.get_column("y_d").to_numpy(), lam_d)
    print(f"lambda_o={lam_o} lambda_d={lam_d}")
    Xd = np.hstack([np.ones((len(X), 1)), X])
    print(f"game y_o spearman: {spearman_corr(Xd @ beta_o, games['y_o'].to_numpy()):.3f}")
    print(f"game y_d spearman: {spearman_corr(Xd @ beta_d, games['y_d'].to_numpy()):.3f}")

    prefix = get_player_value_constants(LEAGUE).bundle_prefix
    save_artifact(
        f"{prefix}_box_bpm",
        {
            "league": LEAGUE,
            "method": "team_constrained_game_z",
            "feature_cols": FEATURES,
            "feature_mean": mu,
            "feature_sd": sd,
            "z_clip": 4.0,
            "obpm_coef": beta_o.tolist(),
            "dbpm_coef": beta_d.tolist(),
            "lambda_o": lam_o,
            "lambda_d": lam_d,
            "min_minutes": MIN_MINUTES,
            "train_seasons": SEASONS,
            "provenance": {"script": "tools/models/mbb_player_value/fit_box_bpm.py", "original_fit": "2026-07-07"},
        },
    )
    print(f"wrote {prefix}_box_bpm.json")


if __name__ == "__main__":
    main()
