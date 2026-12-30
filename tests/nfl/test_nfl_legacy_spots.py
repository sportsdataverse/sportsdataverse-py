"""Full ESPN captures from nfl-raw. Oracle: nflverse, identified by game and NFL play id below."""

from __future__ import annotations

import gzip
import json

import polars as pl
import pytest

import sportsdataverse.nfl.nfl_fourth_down as nfl_fourth_down
from sportsdataverse.nfl import NFLPlayProcess
from tests.nfl._whole_game import FIX


def _plays(game_id: int) -> pl.DataFrame:
    with gzip.open(FIX / "legacy_spots" / f"summary_{game_id}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(nfl_fourth_down, "_try_load", lambda name: None)
        proc = NFLPlayProcess(gameId=game_id, join_participants=False)
        proc.espn_nfl_pbp(summary=summary)
        proc.run_processing_pipeline()
    return proc.plays_frame


def test_replay_catch_cut_off_before_yardage():
    # 2013_02_TEN_HOU, 4034. The restatement ends at "pushed ob at TEN 2".
    plays = _plays(330915034)
    catch = plays.filter(pl.col("id") == 3309150344034).row(0, named=True)
    assert catch["text"].endswith("pushed ob at TEN 2")
    assert catch["completion"] and catch["pass_attempt"]
    assert catch["yds_receiving"] == 21
    assert (catch["start.yardsToEndzone"], catch["end.yardsToEndzone"]) == (23, 2)


@pytest.mark.parametrize(
    ("game", "expected"),
    [
        (320920029, [(91, 14, "yds_receiving"), (119, 12, "yds_receiving")]),  # 2012_03_NYG_CAR 2116, 2675
        (320923007, [(193, 0, "yds_receiving")]),  # 2012_03_HOU_DEN 3738
        (321007028, [(98, 12, "yds_rushed")]),  # 2012_05_ATL_WAS 2080
    ],
)
def test_drive_start_after_touchback(game, expected):
    plays = _plays(game)
    for pid, gain, yards in expected:
        row = plays.filter(pl.col("id") == int(f"{game}{pid:04d}")).row(0, named=True)
        assert row["start.yardsToEndzone"] == row["start.yard"] == 80
        assert row["end.yardsToEndzone"] == 80 - gain
        assert row[yards] == row["statYardage"] == gain
        assert not row["int"]
    if game == 321007028:
        timeout = plays.filter(pl.col("id") == 3210070280099).row(0, named=True)
        assert timeout["start.yardsToEndzone"] == timeout["end.yardsToEndzone"] == 68


@pytest.mark.parametrize(
    ("game", "play", "spot", "to_go", "epa"),
    [
        (311106023, 3111060230003, 76, 10, -0.20),  # 2011_09_BAL_PIT 97, "1st & Goal at PIT 0" from its own 24
        (400554207, 4005542074237, 3, 3, 1.03),  # 2014_04_GB_CHI 3318, "1st & 3 at CHI 0"
    ],
)
def test_no_snap_starts_on_a_goal_line(game, play, spot, to_go, epa):
    row = _plays(game).row(by_predicate=pl.col("id") == play, named=True)
    assert (row["start.yardsToEndzone"], row["start.yard"], row["start.distance"]) == (spot, spot, to_go)
    assert row["EPA"] == pytest.approx(epa, abs=0.12)


@pytest.mark.parametrize(
    ("game", "play", "before", "after", "wpa"),
    [
        (400554207, 4005542074237, (17, 31), (17, 38), 0.045),  # 2014_04_GB_CHI 3318, fourth quarter
        (401671730, 4016717304283, (7, 17), (14, 17), 0.118),  # 2024_07_SEA_ATL 2485, third quarter
    ],
)
def test_a_second_half_score_filed_after_the_game_returns_to_its_drive(game, play, before, after, wpa):
    plays = _plays(game)
    i = plays["id"].to_list().index(play)
    score = plays.row(i, named=True)
    assert (score["start.homeScore"], score["start.awayScore"]) == before
    assert (score["homeScore"], score["awayScore"]) == after
    assert score["start.pos_team.id"] == score["end.pos_team.id"] == plays["start.pos_team.id"][i - 1]
    # the scorer's own win probability: read after the final whistle it fell, by 0.10 for the Falcons
    assert score["wpa"] == pytest.approx(wpa, abs=0.05)
    assert plays["start.adj_TimeSecsRem"][i - 1] >= score["start.adj_TimeSecsRem"]
    assert plays["start.adj_TimeSecsRem"][-1] < 60
