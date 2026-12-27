"""Catcher-framing oracle gate vs Savant's real 2024 leaderboard.

Corpus: tests/fixtures/mlb_fielding/pitches_2024-06.parquet (one month, 116k
pitches) vs lb_catcher_framing_2024.parquet (a FULL-SEASON leaderboard --
see tests/fixtures/mlb_fielding/README.md). This is a month-vs-season scope
mismatch; the like-for-like FULL-SEASON gate lives in
``test_mlb_fielding_oracle_live.py`` (``@skip_if_no_live``).

Gate (never lower to pass -- debug the model instead): Pearson >= 0.50
(observed 0.557, n=48, at min_takes>=500; 0.526 before the runs were centered). ``mlb_catcher_framing`` follows
Savant's method -- a smooth logistic P(called strike | zone location) with
framing runs summed over SHADOW-ZONE takes only. Like for like on the FULL 2024
season it reads **0.945** (n=58 -- see the live gate; 0.885 before centering),
past the design's 0.90. The 0.47 once documented here as a feature ceiling came from a "2024"
fixture that held partial 2026 data (see the fixtures README).

Real Savant column names (differ from the plan's assumed names): the
leaderboard's id column is `id` (not `player_id`), and the framing-runs
column is `rv_tot` (not `runs_extra_strikes` -- no such column exists in the
real payload).
"""

import polars as pl

from sportsdataverse.mlb.mlb_catcher_framing import mlb_catcher_framing
from sportsdataverse.mlb.mlb_run_values import pearson_corr

FIXTURE_DIR = "tests/fixtures/mlb_fielding"


def test_a_regular_season_adds_up_to_zero():
    """Observed without centering on this month: -56.7 framing runs and -171.3 strikes, 26 of 81 catchers above zero."""
    pitches = pl.read_parquet(f"{FIXTURE_DIR}/pitches_2024-06.parquet").with_columns(pl.lit("R").alias("game_type"))
    out = mlb_catcher_framing(pitches)
    assert out.height == 81
    assert abs(out["framing_runs"].sum()) < 1e-6
    assert abs(out["strikes_gained"].sum()) < 1e-6


def test_framing_matches_savant_month_vs_season():
    # The fixture predates game_type capture; all 401 of its June 2024 games are
    # regular-season (game_type "R" in the producer's raw Savant months).
    pitches = pl.read_parquet(f"{FIXTURE_DIR}/pitches_2024-06.parquet").with_columns(pl.lit("R").alias("game_type"))
    sav = pl.read_parquet(f"{FIXTURE_DIR}/lb_catcher_framing_2024.parquet")

    mine = mlb_catcher_framing(pitches).filter(pl.col("takes") >= 500)
    assert mine.schema["catcher_id"] == pl.Utf8

    sav = sav.with_columns(pl.col("id").cast(pl.Int64).cast(pl.Utf8).alias("catcher_id"))
    assert sav.schema["catcher_id"] == mine.schema["catcher_id"]

    j = mine.join(sav.select("catcher_id", "rv_tot"), on="catcher_id", how="inner")
    assert j.height >= 20, f"join produced only {j.height} catchers -- capture too sparse to gate"

    r = pearson_corr(j["framing_runs"].to_numpy(), j["rv_tot"].to_numpy())
    assert r >= 0.50, f"framing corr {r:.3f} < 0.50 -- debug grid/normalization/run-value, do NOT lower the gate"
