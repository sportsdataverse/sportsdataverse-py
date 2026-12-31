"""Completed ESPN games from sportsdataverse/cfbfastR-cfb-raw at 68a3a9f41c.

The gzip captures keep boxscore, drives, gameInfo, header, pickcenter and scoringPlays
from cfb/json/raw/<game>.json. Spreads and totals come from the 2026 season release.
"""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from sportsdataverse.errors import DefaultOddsWarning

FIX = Path(__file__).parent / "fixtures" / "score_continuity"
ODDS = {
    401864537: (8.5, False, 39.5),
    401866447: (14.5, True, 51.5),
    401858308: (2.5, False, 55.5),
}


def _summary(game):
    with gzip.open(FIX / f"summary_{game}.json.gz", "rt", encoding="utf8") as f:
        return json.load(f)


def _process(game, summary=None):
    spread, favorite, total = ODDS[game]
    odds = {"gameSpread": spread, "homeFavorite": favorite, "overUnder": total, "gameSpreadAvailable": True}
    proc = CFBPlayProcess(gameId=game, odds_override=odds)
    proc.espn_cfb_pbp(summary=_summary(game) if summary is None else summary)
    proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return proc.plays_frame.sort("game_play_number")


def test_hawaii_trails_before_the_pick_six():
    # The penalty and the next six rows drop NDSU's 14 back to 7. The final is correct.
    plays = _process(401864537)
    score = plays.filter(pl.col("id") == 401864537619)["game_play_number"].item()
    pick = plays.filter(pl.col("id") == 401864537653).row(0, named=True)
    drive = plays.filter(pl.col("game_play_number").is_between(score, pick["game_play_number"] - 1))
    assert drive.height == 9
    assert set(drive.select("homeScore", "awayScore").rows()) == {(13, 14)}
    # The scoring row includes the conversion. The kickoff and the pick are
    # viewed from the other team's perspective after the intervening timeout.
    assert drive.filter(pl.col("id").is_in([401864537619, 401864537621, 401864537630])).select(
        "start.pos_team_score", "end.pos_team_score", "pos_score_pts", "pos_score_diff_start", "scrimmage_play"
    ).rows() == [(7, 14, 7, -6, True), (14, 14, 0, 1, False), (13, 13, 0, -1, False)]
    assert (pick["start.def_pos_team_score"], pick["end.def_pos_team_score"], pick["pos_score_pts"]) == (14, 21, -7)
    assert pick["pos_score_diff_start"] == -1
    # Hawai'i has used one timeout of the half and NDSU none, as Fox numbers them; it read 0 and 1 left with the
    # television breaks charged (win probability 0.439224, added -0.337021).
    assert (pick["start.homeTeamTimeouts"], pick["start.awayTeamTimeouts"]) == (2, 3)
    assert pick["wp_before"] == pytest.approx(0.427614, abs=1e-5)
    assert pick["wpa"] == pytest.approx(-0.325484, abs=1e-5)


def test_nullified_touchdown_is_not_a_high_water_mark():
    plays = _process(401866447)
    assert plays.filter(pl.col("id") == 401866447638)["homeScore"].item() == 27
    assert plays.filter(pl.col("id") == 401866447667)["homeScore"].item() == 34


def test_failed_conversion_does_not_count_the_attempted_two():
    with pytest.warns(DefaultOddsWarning, match="401858308: no pregame total"):
        plays = _process(401858308)
    assert plays.filter(pl.col("id") == 401858308407)["awayScore"].item() == 23
    assert plays.filter(pl.col("id") == 401858308448)["awayScore"].item() == 30
    assert plays["awayScore"][-1] == 44


def test_missing_scoring_event_cannot_authorize_a_rebuild():
    # A partial scoring summary cannot account for the final. Keep the feed, including
    # the suspect drop, rather than manufacturing a lead from an incomplete timeline.
    summary = _summary(401864537)
    summary["scoringPlays"] = summary["scoringPlays"][:-1]
    plays = _process(401864537, summary)
    assert plays.filter(pl.col("id") == 401864537653)["pos_score_diff_start"].item() == 6
