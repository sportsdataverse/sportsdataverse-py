"""Catcher blocking + throwing oracle vs Savant's real 2024 leaderboards.

Corpus: tests/fixtures/mlb_fielding/pitches_2024-06.parquet (one month) vs
lb_catcher_blocking_2024.parquet / lb_catcher_throwing_2024.parquet
(FULL-SEASON leaderboards -- see tests/fixtures/mlb_fielding/README.md).

**Throwing model bug fixed (0.0.x):** ``mlb_catcher_throwing`` previously
computed expected caught-stealing by binning the catcher's OWN pop time, which
cancels exactly the pop-time skill Savant credits. Expected CS is now the
catcher-INDEPENDENT per-base league CS rate, so a catcher's caught-stealings
above that baseline (driven by their arm) survive as signal. Full-season 2024
Pearson: throwing **0.476** (n=66; gated in ``test_mlb_fielding_oracle_live.py``),
blocking 0.157 (n=66, not gated).

**Known data limit (documented, not silently passed over):** SB/CS attempts
in this feed are narrated only as a `des`-text clause on a *different* batter's
plate appearance (see `mlb_stolen_base.py`'s module docstring); the `events`
column carries none. Only ~401 of ~1773 real season attempts are recoverable,
so per-catcher samples stay thin, above all in one month (0.279, n=34, here).
Per the "never lower the gate to pass" rule, these OFFLINE month tests do NOT assert an arbitrary magnitude floor rounded
from noise -- they assert the pipelines wire together correctly on real data;
the numeric full-season floors live in the ``@skip_if_no_live`` gate.
"""

import hashlib
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mlb.mlb_catcher_defense import mlb_catcher_blocking, mlb_catcher_throwing
from sportsdataverse.mlb.mlb_stolen_base import sb_attempts_from_pitches
from tests.conftest import skip_if_no_live
from tools.models.mlb_fielding.capture_oracle import LEADERBOARDS, archived_share, check_season, stated_seasons

FIXTURE_DIR = "tests/fixtures/mlb_fielding"


def test_blocking_pipeline_wires_on_real_capture():
    pitches = pl.read_parquet(f"{FIXTURE_DIR}/pitches_2024-06.parquet")
    sav = pl.read_parquet(f"{FIXTURE_DIR}/lb_catcher_blocking_2024.parquet").with_columns(
        pl.col("player_id").cast(pl.Int64).cast(pl.Utf8).alias("catcher_id")
    )

    mine = mlb_catcher_blocking(pitches)
    assert mine.schema["catcher_id"] == pl.Utf8
    assert mine.height > 0, "no block opportunities detected on a real month of pitches"
    assert sav.schema["catcher_id"] == mine.schema["catcher_id"]

    j = mine.join(sav.select("catcher_id", "catcher_blocking_runs"), on="catcher_id", how="inner")
    assert j.height >= 10, f"join produced only {j.height} catchers against the real leaderboard"


def test_throwing_pipeline_wires_on_real_capture():
    pitches = pl.read_parquet(f"{FIXTURE_DIR}/pitches_2024-06.parquet")
    sb_attempts = sb_attempts_from_pitches(pitches)
    assert sb_attempts.height > 0, "no SB/CS attempts detected via des-text on a real month of pitches"

    poptime = pl.read_parquet(f"{FIXTURE_DIR}/lb_poptime_2024.parquet").with_columns(
        pl.col("entity_id").cast(pl.Int64).cast(pl.Utf8).alias("catcher_id")
    )
    sav = pl.read_parquet(f"{FIXTURE_DIR}/lb_catcher_throwing_2024.parquet").with_columns(
        pl.col("player_id").cast(pl.Int64).cast(pl.Utf8).alias("catcher_id")
    )

    mine = mlb_catcher_throwing(sb_attempts, poptime)
    assert mine.schema["catcher_id"] == pl.Utf8
    assert sav.schema["catcher_id"] == mine.schema["catcher_id"]

    j = mine.join(sav.select("catcher_id", "catcher_stealing_runs"), on="catcher_id", how="inner")
    assert j.height >= 10, f"join produced only {j.height} catchers against the real leaderboard"


#: Boards that name no season, and the sha256 of the file whose numbers were found to be the archived 2024 board's
#: (2026-12-22, ``check_season`` in ``tools/models/mlb_fielding/capture_oracle.py``). A recapture changes the
#: hash: run the live test below, then put the new one here.
SEASON_FROM_THE_ARCHIVE = {
    "lb_arm_strength_2024": "9291ae6c3579c3dfe1088b8a868cdcd6fd320da5ebb2abe283fd95a89b30e2de",
    "lb_catch_probability_2024": "16cc3b645aee0e57b218b3d3e510d8ceae5537d730006adf7969861eea115eeb",
    "lb_catcher_framing_2024": "170dd64ce459f95558a00a732982f18dcc75eb5b8e9fd14093c6b81d4ba41773",
    "lb_poptime_2024": "7e2d7fd626745012c622e8b4065b8212e53a3fbf7eeb294cdff2aba106803454",
    "lb_sprint_speed_2024": "d1ff353e0d906e8a46879074263ed66a01924ea054d15e800b069b6bfd6f5c76",
}


def test_leaderboard_fixtures_hold_the_2024_season():
    """Savant answers the current season when it does not know a season parameter (see the README).

    A board either names 2024 itself or is one of the files dated against the archive: a file that names no
    season passed this test unchecked until 2026-12-22.
    """
    stated, dated = {}, {}
    for name in LEADERBOARDS:
        path = Path(FIXTURE_DIR) / f"{name}.parquet"
        years = stated_seasons(pl.read_parquet(path))
        if years:
            stated[name] = years
        else:
            dated[name] = hashlib.sha256(path.read_bytes()).hexdigest()
    assert {p.stem for p in Path(FIXTURE_DIR).glob("lb_*.parquet")} == set(LEADERBOARDS)
    assert stated == dict.fromkeys(set(LEADERBOARDS) - set(SEASON_FROM_THE_ARCHIVE), {2024})
    assert dated == SEASON_FROM_THE_ARCHIVE


@skip_if_no_live
@pytest.mark.parametrize("name", sorted(LEADERBOARDS))
def test_leaderboard_fixtures_match_the_archived_2024_boards(name: str):
    """Observed 2026-12-22: 97.9% to 100% of each file's numbers are the 2024 board's, 1% to 46% another season's."""
    df = pl.read_parquet(f"{FIXTURE_DIR}/{name}.parquet")
    _, board, key = LEADERBOARDS[name]
    check_season(name, df)
    assert archived_share(df, board, key, 2024) >= 0.95
    assert max(archived_share(df, board, key, season) for season in (2023, 2025)) <= 0.5
    if not stated_seasons(df):
        with pytest.raises(ValueError, match="names no season"):
            check_season(name, df, 2023)
