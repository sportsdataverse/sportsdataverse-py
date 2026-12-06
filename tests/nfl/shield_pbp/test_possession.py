"""The shared possession / per-play flags on the Shield build (``shield_pbp.possession``), on the 2024 BAL-KC game."""

from __future__ import annotations

import gzip
import json
from functools import cache
from pathlib import Path

import polars as pl

from sportsdataverse.nfl.shield_pbp.build import build_pbp
from sportsdataverse.nfl.shield_pbp.possession import _OUTPUTS, add_shield_possession_flags

FIX = Path(__file__).resolve().parents[2] / "fixtures" / "nfl_shield"


@cache
def _df(name: str = "2024_01_BAL_KC") -> pl.DataFrame:
    return build_pbp(json.loads(gzip.decompress((FIX / f"{name}.json.gz").read_bytes())))


def _play(pattern: str) -> dict:
    rows = _df().filter(pl.col("desc").str.contains(pattern))
    assert rows.height == 1, pattern
    return rows.row(0, named=True)


def test_the_build_carries_the_flags_in_their_dtypes_and_drops_the_timeouts_after():
    df = _df()
    assert all(c in df.columns for c in _OUTPUTS)
    assert df.schema["secs_since_prev_snap"] == pl.Float64
    assert all(df.schema[c] == pl.Int8 for c in _OUTPUTS if c != "secs_since_prev_snap")
    assert df.filter(pl.col("desc").str.contains("Timeout #")).is_empty()
    assert df["secs_since_prev_snap"].is_not_null().sum() > 50  # time_of_day's milliseconds are read


def test_after_timeout_follows_a_team_timeout_not_an_official_one():
    assert _play(r"\(:21\) \(Shotgun\) L.Jackson pass incomplete")["after_timeout"] == 1  # Timeout #2 by BAL
    assert _play(r"\(11:28\) \(Shotgun\) L.Jackson")["after_timeout"] == 0  # "Timeout at 11:28." (TV)
    assert _play(r"\(9:39\) I.Pacheco right tackle")["after_timeout"] == 0  # right after "Timeout at 09:39."


def test_a_scramble_is_scored_on_its_rushing_yards():
    # nflverse marks it pass 1 / rush 0; 2nd and 3, 10 yards: a success, and explosive on the ground
    play = _play(r"\(1:36\) \(Shotgun\) L.Jackson scrambles")
    assert (play["pass"], play["success_yards"], play["explosive_yards"]) == (1, 1, 1)


def test_a_recompute_replaces_the_columns_and_an_empty_frame_keeps_the_schema():
    # the built frame has no TIMEOUT rows left, so a recompute there cannot see them: it only must not duplicate
    df = _df()
    again = add_shield_possession_flags(df)
    assert again.columns == df.columns and again.height == df.height
    assert again.select("success_yards", "explosive_yards").equals(df.select("success_yards", "explosive_yards"))
    empty = add_shield_possession_flags(df.head(0))
    assert empty.columns == df.columns and empty.height == 0


def test_hurry_up_is_null_on_a_game_whose_text_tags_no_no_huddle():
    # Shield tags no-huddle stadium by stadium (SD's 2015 home games mostly have none), so such a game is unknown
    snaps = pl.col("play_type").is_in(["run", "pass"])
    untagged = _df("2015_01_DET_SD").filter(snaps)
    assert untagged["hurry_up"].null_count() == untagged.height
    assert set(_df().filter(snaps)["hurry_up"].to_list()) <= {0, 1}  # BAL-KC tags 9 snaps


def test_a_kneel_down_is_not_a_snap():
    assert _play(r"\(:03\) P.Mahomes kneels")["secs_since_prev_snap"] is None


def test_a_run_two_point_try_is_not_scored():
    try_run = pl.DataFrame(
        {
            "game_id": ["g", "g"],
            "play_type": ["run", "run"],
            "desc": ["TWO-POINT CONVERSION ATTEMPT. A.Back rushes up the middle. ATTEMPT SUCCEEDS.", "A.Back run"],
            "two_point_attempt": [1, 0],
            "rush_attempt": [1, 1],
            "pass_attempt": [0, 0],
            "rushing_yards": [2, 12],
            "down": [None, 1],
            "ydstogo": [None, 10],
            "fixed_drive": [1, 2],
            "season": [2025, 2025],
        }
    )
    assert add_shield_possession_flags(try_run)["success_yards"].to_list() == [None, 1]


def test_a_two_point_try_is_neither_a_snap_nor_a_scored_play():
    tries = _df("2003_19_CAR_STL").filter(pl.col("two_point_attempt") == 1)
    assert tries.height == 1
    assert tries.select("success_yards", "explosive_yards", "secs_since_prev_snap").row(0) == (None, None, None)
