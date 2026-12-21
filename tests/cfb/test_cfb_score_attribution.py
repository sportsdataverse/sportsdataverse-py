"""Real ESPN summaries from sportsdataverse/cfbfastR-cfb-raw@6a95852148, cfb/json/raw.

Captures retain boxscore, drives, gameInfo, header, pickcenter and scoringPlays.
Pregame odds are pinned to the archived game inputs.
"""

import gzip
import json
from pathlib import Path

import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

FIX = Path(__file__).parent / "fixtures" / "score_attribution"
ODDS = {
    401858278: {"gameSpread": 8.5, "homeFavorite": False, "overUnder": 58.5, "gameSpreadAvailable": True},
    401862844: {"gameSpread": 3.0, "homeFavorite": False, "overUnder": 40.5, "gameSpreadAvailable": True},
    401869933: {"gameSpread": 3.0, "homeFavorite": True, "overUnder": 60.5, "gameSpreadAvailable": True},
    401858274: {"gameSpread": 20.5, "homeFavorite": True, "overUnder": 50.5, "gameSpreadAvailable": True},
    401866454: {"gameSpread": 6.5, "homeFavorite": True, "overUnder": 45.5, "gameSpreadAvailable": True},
    401862703: {"gameSpread": 4.5, "homeFavorite": False, "overUnder": 59.5, "gameSpreadAvailable": True},
}


def _process(game):
    with gzip.open(FIX / f"{game}.json.gz", "rt", encoding="utf8") as f:
        summary = json.load(f)
    proc = CFBPlayProcess(gameId=game, odds_override=ODDS[game])
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return proc.plays_frame.sort("game_play_number")


def test_smu_conversion_and_safety():
    df = _process(401858278)
    for play, home, away in [(499, 20, 17), (640, 20, 19), (751, 20, 27), (746, 23, 27), (756, 23, 27)]:
        row = df.filter(df["id"] == 401858278000 + play).row(0, named=True)
        assert (row["homeScore"], row["awayScore"]) == (home, away)
    assert row["start.awayScore"] == 27
    assert abs(row["wpa"]) < 0.1


@pytest.mark.parametrize(
    ("game", "first", "second", "board"), [(401862844, 325, 316, (17, 14)), (401869933, 444, 414, (21, 34))]
)
def test_crossed_scoring_drives(game, first, second, board):
    df = _process(game)
    ids = df["id"].to_list()
    a, b = ids.index(game * 1000 + first), ids.index(game * 1000 + second)
    assert a < b
    assert df.select("homeScore", "awayScore").row(a) == board
    assert df.select("start.homeScore", "start.awayScore").row(b) == board


def test_split_touchdown_is_credited_in_full():
    df = _process(401858274)
    scored = df.filter(df["id"] == 401858274522).row(0, named=True)
    assert (scored["start.awayScore"], scored["awayScore"]) == (7, 14)
    for play in [401858274399, 401858274479, 401858274534, 401858274587]:
        row = df.filter(df["id"] == play).row(0, named=True)
        assert (row["homeScore"], row["awayScore"]) == (row["start.homeScore"], row["start.awayScore"])


def test_replayed_first_down_and_overtime_winner():
    df = _process(401866454)
    for play, before, after in [(181, 7, 7), (170, 7, 14), (611, 24, 24), (644, 24, 31)]:
        row = df.filter(df["id"] == 401866454000 + play).row(0, named=True)
        assert (row["start.homeScore"], row["homeScore"]) == (before, after)
    winner = df.filter(df["id"] == 401866454866).row(0, named=True)
    assert (winner["start.awayScore"], winner["awayScore"]) == (31, 34)


def test_failed_conversion_carries_no_points():
    df = _process(401862703)
    kick = df.filter(df["id"] == 401862703438).row(0, named=True)
    assert kick["homeScore"] == kick["start.homeScore"] == 31
    td = df.filter(df["id"] == 401862703728).row(0, named=True)
    assert td["awayScore"] - td["start.awayScore"] == 6
