"""Full-season live oracle gates for the T6.3 fielding/catching models.

These take the **full 2024 regular season** pitch-by-pitch from Baseball
Savant (one pull, shared with the hitting gates through ``tests/mlb/conftest.py``)
and correlate each model's full-season output against the
committed full-season leaderboards, like-for-like -- closing the month-vs-season
scope gap the offline gates carry (see each offline test's docstring). Gated by
``@skip_if_no_live`` (env ``SDV_PY_LIVE_TESTS=1``); the pull takes 20 to 60
minutes, so these run only when a contributor explicitly enables the live suite.

FLOORS are the **observed full-season Pearson**, rounded down with margin --
NOT the design targets (which need Savant's proprietary tracking data this
public per-pitch feed lacks). Observed values from
``tools/models/mlb_fullseason/measure_deferred_gates.py`` on the 2024 season
(710,632 pitches):

    OAA               Pearson 0.607  (n=272)  -> floor 0.55
    FRAMING           Pearson 0.884  (n=58)   -> floor 0.80
    CATCHER_THROWING  Pearson 0.476  (n=66)   -> floor 0.40

Until 2026-12-15 the framing and throwing floors were 0.40 and 0.03: their
"2024" leaderboard fixtures held partial 2026 data (see the fixtures README),
which read 0.463 (n=44) and 0.073 (n=52) on the same pitches.

Catcher blocking needs no live pull: ``test_mlb_catcher_defense_oracle.py`` gates it on the whole season.

OAA lacks fielder start coordinates. Catcher throwing sees only ~401 of ~1773
real SB/CS attempts: the ones narrated in the ``des`` text this feed exposes
(``events`` carries none).
"""

from __future__ import annotations

import polars as pl
import pytest

from sportsdataverse.mlb.mlb_catcher_defense import mlb_catcher_throwing
from sportsdataverse.mlb.mlb_catcher_framing import mlb_catcher_framing
from sportsdataverse.mlb.mlb_fielding_oaa import mlb_fielding_oaa
from sportsdataverse.mlb.mlb_run_values import pearson_corr
from sportsdataverse.mlb.mlb_stolen_base import sb_attempts_from_pitches
from tests.conftest import skip_if_no_live
from tests.mlb.conftest import SeasonPull

FIXTURE_DIR = "tests/fixtures/mlb_fielding"
SEASON_START, SEASON_END = "2024-03-28", "2024-09-29"


@skip_if_no_live
@pytest.mark.xdist_group("mlb_statcast_2024")
def test_fielding_models_full_season_concurrent_validity_live(statcast_2024: SeasonPull) -> None:
    pitches = statcast_2024(SEASON_START, SEASON_END)
    assert pitches.height > 500_000, f"full-season pull returned only {pitches.height} pitches"

    # -- OAA: per-position catch-probability logistic vs Savant OAA -----------
    bip = pitches.filter(pl.col("type") == "X")
    oaa = (
        mlb_fielding_oaa(bip)
        .group_by("fielder_id")
        .agg(pl.col("oaa").sum().alias("oaa"), pl.col("opportunities").sum().alias("opportunities"))
    )
    sav_oaa = pl.read_parquet(f"{FIXTURE_DIR}/lb_oaa_2024.parquet").with_columns(
        pl.col("player_id").cast(pl.Int64).cast(pl.Utf8).alias("fielder_id")
    )
    j = oaa.join(sav_oaa.select("fielder_id", "outs_above_average"), on="fielder_id", how="inner")
    assert j.height >= 200, f"OAA join too sparse: {j.height}"
    r_oaa = pearson_corr(j["oaa"].to_numpy(), j["outs_above_average"].to_numpy())
    assert r_oaa >= 0.55, f"OAA full-season corr {r_oaa:.3f} < 0.55 (observed 0.607)"

    # -- FRAMING: smooth logistic + shadow zone vs Savant rv_tot --------------
    framing = mlb_catcher_framing(pitches).filter(pl.col("takes") >= 500)
    sav_fr = pl.read_parquet(f"{FIXTURE_DIR}/lb_catcher_framing_2024.parquet").with_columns(
        pl.col("id").cast(pl.Int64).cast(pl.Utf8).alias("catcher_id")
    )
    jf = framing.join(sav_fr.select("catcher_id", "rv_tot"), on="catcher_id", how="inner")
    assert jf.height >= 30, f"framing join too sparse: {jf.height}"
    r_fr = pearson_corr(jf["framing_runs"].to_numpy(), jf["rv_tot"].to_numpy())
    assert r_fr >= 0.90, f"framing full-season corr {r_fr:.3f} < 0.90 (observed 0.945)"
    gap = (jf["framing_runs"] - jf["rv_tot"]).mean()
    assert abs(gap) <= 1.0, f"framing runs sit {gap:.2f} off Savant's on average (observed -0.2; -5.2 uncentered)"

    # -- CATCHER_THROWING: caught-stealing above per-base baseline ------------
    sb_attempts = sb_attempts_from_pitches(pitches)
    throwing = mlb_catcher_throwing(sb_attempts)
    sav_th = pl.read_parquet(f"{FIXTURE_DIR}/lb_catcher_throwing_2024.parquet").with_columns(
        pl.col("player_id").cast(pl.Int64).cast(pl.Utf8).alias("catcher_id")
    )
    jt = throwing.join(sav_th.select("catcher_id", "catcher_stealing_runs"), on="catcher_id", how="inner")
    assert jt.height >= 30, f"throwing join too sparse: {jt.height}"
    r_th = pearson_corr(jt["throwing_runs"].to_numpy(), jt["catcher_stealing_runs"].to_numpy())
    assert r_th >= 0.40, f"catcher-throwing full-season corr {r_th:.3f} < 0.40 (observed 0.476)"
