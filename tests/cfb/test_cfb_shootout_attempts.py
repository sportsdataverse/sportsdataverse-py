"""Real 2026 summaries from sportsdataverse/cfbfastR-cfb-raw@68a3a9f41c, cfb/json/raw.

Captures retain boxscore, drives, gameInfo, header, pickcenter and scoringPlays.
Pregame odds are pinned to the corresponding 2026 play-by-play release rows.
"""

import gzip
import json
from pathlib import Path

import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

FIX = Path(__file__).parent / "fixtures" / "shootout_attempts"
ODDS = {401858528: {"gameSpread": 3.5, "homeFavorite": False, "overUnder": 36.5, "gameSpreadAvailable": True}}


def _process(game):
    with gzip.open(FIX / f"{game}.json.gz", "rt", encoding="utf8") as f:
        summary = json.load(f)
    proc = CFBPlayProcess(gameId=game, odds_override=ODDS[game])
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return proc.plays_frame.sort("game_play_number")


def test_ucla_miss_and_michigan_winner():
    tries = _process(401858528).tail(2)
    assert tries.select("id", "type.text", "homeScore", "awayScore").rows() == [
        (401858528819, "Two Point Pass", 16, 16),
        (401858528828, "Two Point Pass", 18, 16),
    ]
    assert tries["start.pos_team.id"].to_list() == [26, 130]
    assert tries["EP_end"].to_list() == [0, 2]
    assert tries["wpa"].is_finite().all() and tries["wpa"].null_count() == 0
    assert tries["wpa"][0] < 0 < tries["wpa"][1]
    assert tries["home_wp_after"][0] == pytest.approx(tries["home_wp_before"][1])
    assert tries["home_wp_after"][1] == 1
