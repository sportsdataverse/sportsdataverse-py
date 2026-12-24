"""What a play that gained nothing, a try, and a row with no team on it carry (real Shield games)."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest
from sportsdataverse.nfl.ep_wp import enrich_nfl_pbp
from sportsdataverse.nfl.shield_pbp.build import build_pbp
from sportsdataverse.nfl.shield_pbp.to_espn_summary import _stat_yardage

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
    for col in (
        "posteam_score",
        "defteam_score",
        "score_differential",
        "posteam_timeouts_remaining",
        "defteam_timeouts_remaining",
        "yards_gained",
    ):
        assert nobody[col].null_count() == nobody.height, col
    assert df.filter(pl.col("posteam").is_not_null())["score_differential"].null_count() == 0


@pytest.mark.parametrize("name, play", [("2003_19_CAR_STL", 3481), ("2025_02_SEA_PIT", 1755)])
def test_a_good_two_point_try_gains_two(name, play):
    assert _build(name).filter(pl.col("play_id") == play)["yards_gained"].to_list() == [2]


def test_a_note_with_no_team_does_not_set_the_values_before_it():
    # play 582 is a note with a down and no team; scored anyway, it left the failed fourth down before it with
    # +0.56 of wpa (nflverse -0.08) and -0.28 of epa (nflverse -1.57), and took +2.55 of epa itself (nflverse 0)
    # EPA and WPA use bundled models. Fourth-down decisions require an unrelated download.
    game = enrich_nfl_pbp(_build("2003_09_NO_TB"), method="lead_diff", add_fourth_down=False).filter(
        pl.col("play_id").is_in([563, 582])
    )
    (wpa, epa), note = game.select("wpa", "epa").rows()[0], game["epa"][1]
    assert wpa < 0 and epa < -1 and note == pytest.approx(0, abs=1e-6)


def test_espn_yardage_on_grounding_and_interceptions():
    # nflfastR's yards_gained is 0 on both; ESPN books the grounding loss and the interception return
    grounding = {"incomplete_pass": 1, "penalty": 1, "yards_gained": 0}
    assert _stat_yardage("PASS", {"yardsGained": -10}, grounding) == -10
    assert _stat_yardage("PASS", {"yardsGained": -10}, {**grounding, "penalty": 0}) == 0
    pick = {"interception": 1, "return_yards": 22, "yards_gained": 0}
    assert _stat_yardage("PASS", {"yardsGained": 5}, pick) == 22
