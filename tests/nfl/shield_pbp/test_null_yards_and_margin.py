"""What a play that gained nothing, a try, and a row with no team on it carry (real Shield games)."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest
from sportsdataverse.nfl.shield_pbp.build import build_pbp

FIX = Path(__file__).parents[2] / "fixtures" / "nfl_shield"


def _build(name: str) -> pl.DataFrame:
    return build_pbp(json.loads(gzip.open(FIX / f"{name}.json.gz").read()))


@pytest.mark.parametrize("name, plays", [("2005_01_CIN_CLE", [1857, 2809, 3477]), ("2025_03_LA_PHI", [3413])])
def test_a_fourth_down_incompletion_gains_zero_and_turns_the_ball_over(name, plays):
    rows = _build(name).filter(pl.col("play_id").is_in(plays))
    assert rows.height == len(plays)
    assert rows["yards_gained"].to_list() == [0] * len(plays)
    assert set(rows["fixed_drive_result"]) == {"Turnover on downs"}


def test_a_play_with_no_yardage_stat_is_zero_whatever_the_feed_says():
    # the feed credits 9 yards to this blocked field goal; the failed try after it gains nothing
    rows = _build("2025_03_LA_PHI").filter(pl.col("play_id").is_in([3600, 4095])).sort("play_id")
    assert rows["yards_gained"].to_list() == [0, 0]


@pytest.mark.parametrize("name", ["2024_17_DEN_CIN", "2025_20_BUF_DEN"])
def test_a_row_with_no_possession_team_has_no_margin(name):
    df = _build(name)
    nobody = df.filter(pl.col("posteam").is_null())
    assert "END GAME" in nobody["desc"].to_list()
    for col in ("posteam_score", "defteam_score", "score_differential", "yards_gained"):
        assert nobody[col].null_count() == nobody.height, col
    assert df.filter(pl.col("posteam").is_not_null())["score_differential"].null_count() == 0
