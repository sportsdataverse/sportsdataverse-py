"""Real ESPN summaries from sportsdataverse/cfbfastR-cfb-raw@6a95852148, cfb/json/raw.

Captures retain boxscore, drives, gameInfo, header, pickcenter and scoringPlays.
Pregame odds are pinned to the archived game inputs.
"""

import gzip
import json
from pathlib import Path

import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

FIX = Path(__file__).parent / "fixtures" / "enforced_spots"
ODDS = {
    401871045: {"gameSpread": 11.5, "homeFavorite": True, "overUnder": 56.5, "gameSpreadAvailable": True},
    401860906: {"gameSpread": 14.5, "homeFavorite": True, "overUnder": 58.5, "gameSpreadAvailable": True},
    401856694: {"gameSpread": 16.5, "homeFavorite": True, "overUnder": 48.5, "gameSpreadAvailable": True},
    401856748: {"gameSpread": 13.5, "homeFavorite": True, "overUnder": 47.5, "gameSpreadAvailable": True},
    401856704: {"gameSpread": 5.5, "homeFavorite": False, "overUnder": 54.5, "gameSpreadAvailable": True},
    401856698: {"gameSpread": 10.0, "homeFavorite": True, "overUnder": 54.5, "gameSpreadAvailable": True},
    401860889: {"gameSpread": 3.0, "homeFavorite": True, "overUnder": 62.5, "gameSpreadAvailable": True},
    401860893: {"gameSpread": 2.5, "homeFavorite": True, "overUnder": 50.5, "gameSpreadAvailable": True},
}


def _process(game):
    with gzip.open(FIX / f"{game}.json.gz", "rt", encoding="utf8") as f:
        summary = json.load(f)
    proc = CFBPlayProcess(gameId=game, odds_override=ODDS[game])
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return proc.plays_frame.sort("game_play_number")


@pytest.mark.parametrize(("play", "spot"), [(401871045721, 2), (401860906459, 3), (401856694697, 5)])
def test_enforced_first_and_goal(play, spot):
    df = _process(play // 1000)
    row = df.filter(df["id"] == play).row(0, named=True)
    assert row["end.down"] == 1
    assert row["down_1_end"]
    assert row["end.distance"] == row["end.yardsToEndzone"] == spot
    if play == 401871045721:
        next_snap = df.filter(df["id"] == 401871045732).row(0, named=True)
        assert row["EP_end"] == pytest.approx(-next_snap["EP_start"])
        assert row["EPA"] == pytest.approx(-6.63823, abs=1e-4)


def test_overturned_goal_line_placeholder_is_not_a_spot():
    df = _process(401856748)
    row = df.filter(df["id"] == 401856748247).row(0, named=True)
    assert row["end.yardLine"] == 100
    assert row["end.down"] == 2


@pytest.mark.parametrize(("game", "play", "spot"), [(401856704, 401856704349, 73), (401856698, 401856698410, 57)])
def test_first_down_after_flagged_sack_or_missed_kick(game, play, spot):
    df = _process(game)
    index = df["id"].to_list().index(play)
    snap = df.slice(index + 1).filter(df["type.text"][index + 1 :] != "Timeout").row(0, named=True)
    row = df.row(index, named=True)
    assert row["end.down"] == snap["start.down"] == 1
    assert row["end.yardsToEndzone"] == snap["start.yardsToEndzone"] == spot
    assert row["end.distance"] == snap["start.distance"] == 10


@pytest.mark.parametrize(("game", "play", "spot"), [(401860889, 401860889464, 47), (401860893, 401860893657, 13)])
def test_enforcement_replays_first_down_behind_the_sticks(game, play, spot):
    df = _process(game)
    row = df.filter(df["id"] == play).row(0, named=True)
    assert row["end.down"] == 1
    assert row["end.distance"] == 13
    assert row["end.yardsToEndzone"] == spot
    assert spot - 13 == row["start.yardsToEndzone"] - row["start.distance"]
