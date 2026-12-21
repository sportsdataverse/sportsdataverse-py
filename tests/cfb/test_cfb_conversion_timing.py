"""Real 2026 summaries from sportsdataverse/cfbfastR-cfb-raw@68a3a9f41c, cfb/json/raw.

Captures retain boxscore, drives, gameInfo, header, pickcenter and scoringPlays.
Pregame odds are pinned to the corresponding 2026 play-by-play release rows.
"""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

FIX = Path(__file__).parent / "fixtures" / "conversion_timing"
ODDS = {401862800: {"gameSpread": 5.5, "homeFavorite": False, "overUnder": 49.5, "gameSpreadAvailable": True}}


def _process(game):
    with gzip.open(FIX / f"{game}.json.gz", "rt", encoding="utf8") as f:
        summary = json.load(f)
    proc = CFBPlayProcess(gameId=game, odds_override=ODDS[game])
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return proc.plays_frame.sort("game_play_number")


def test_uab_ties_on_the_conversion_before_timeout_and_kick():
    df = _process(401862800)
    seq = df.filter(pl.col("id").is_in([401862800748, 401862800756, 401862800759]))
    assert seq.select("start.homeScore", "homeScore", "awayScore").rows() == [(9, 17, 17), (17, 17, 17), (17, 17, 17)]
    assert seq["two_point_conv_result"][0] == "success"
    assert seq["EP_end"][0] == pytest.approx(8)
    assert seq["wpa"][0] > 0.1
    assert abs(seq["wpa"][2]) < 0.1
