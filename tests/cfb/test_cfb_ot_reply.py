"""ESPN summaries from cfbfastR-cfb-raw@e0ad1de26566, cfb/json/raw.

Retains boxscore, drives, gameInfo, header, pickcenter and scoringPlays.
"""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb import CFBPlayProcess
from sportsdataverse.errors import PlayOrderWarning

pytestmark = pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning")


def _process(game):
    with gzip.open(Path(__file__).parent / f"fixtures/summary_{game}.json.gz", "rt", encoding="utf8") as f:
        summary = json.load(f)
    proc = CFBPlayProcess(gameId=game, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return proc.plays_frame.sort("game_play_number")


def test_recover_the_actual_reply_when_the_first_teams_touchdown_was_filed_last():
    with pytest.warns(PlayOrderWarning, match="401525529"):
        ot = _process(401525529).filter(pl.col("period") == 6)
    # Miami and Clemson each start at the 25 after matching field goals.
    assert ot["id"].to_list() == [
        401525529105242041,
        401525529105252142,
        401525529105252153,
        401525529105000010,
        401525529105252164,
        401525529105262301,
        401525529105000012,
        401525529105262211,
        401525529105262244,
    ]
    assert ot["period.number"].to_list() == [5] * 5 + [6] + [5] * 3
    assert ot["start.pos_team.id"].to_list() == [2390] * 6 + [228] * 3
    assert ot["start.homeScore"].to_list() == [20] * 6 + [28] * 3
    assert ot["start.awayScore"].to_list() == [20] * 9
    assert ot["pos_score_diff_start"].to_list() == [0] * 6 + [-8] * 3
    # The completion at the 3 and the touchdown share a drive even though
    # ESPN assigned only the score to period 6.
    for suffix in ("", "_naive"):
        assert ot["home_wp_after" + suffix][4] == pytest.approx(ot["home_wp_before" + suffix][5])


def test_no_snap_is_created_from_a_drive_result():
    # An interception is listed in the drive summary. The drive contains only "End of OT".
    ot = _process(401532574).filter(pl.col("period") == 6)
    assert ot["start.pos_team.id"].unique().to_list() == [278]
    assert ot["id"][-1] == 401532574105312545


@pytest.mark.parametrize("game", [401525495, 401525905])
def test_early_end_marker_does_not_move_the_winning_points_onto_the_tying_score(game):
    ot = _process(game).filter((pl.col("period") >= 5) & pl.col("scoringPlay"))
    assert ot["period"].to_list() == [5, 5, 6]
    assert ot["start.homeScore"].to_list() == [27, 27, 34]
    assert ot["end.homeScore"].to_list() == [27, 34, 40]
    assert ot["end.awayScore"].to_list() == [34, 34, 34]
    for suffix in ("", "_naive"):
        assert ot["home_wp_after" + suffix][1] == pytest.approx(ot["home_wp_before" + suffix][2])
        assert ot["home_wp_after" + suffix][2] == 1.0
