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

FIX = Path(__file__).parent / "fixtures" / "score_events"
ODDS = {401862830: {"gameSpread": 2.5, "homeFavorite": True, "overUnder": 52.5, "gameSpreadAvailable": True}}


def _process(game):
    with gzip.open(FIX / f"{game}.json.gz", "rt", encoding="utf8") as f:
        summary = json.load(f)
    proc = CFBPlayProcess(gameId=game, odds_override=ODDS[game])
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return proc.plays_frame.sort("game_play_number")


def test_rice_winning_touchdown_not_the_incompletion():
    df = _process(401862830)
    pair = df.filter(pl.col("id").is_in([401862830714, 401862830694]))
    assert pair.select("id", "start.awayScore", "awayScore").rows() == [(401862830714, 24, 24), (401862830694, 24, 31)]
    assert pair["wpa"][0] < 0.1
    assert pair["wpa"][1] > 0.5
    assert pair["wp_after"][0] == pytest.approx(pair["wp_before"][1])
