"""Real 2026 summaries from sportsdataverse/cfbfastR-cfb-raw@68a3a9f41c, cfb/json/raw.

Captures retain boxscore, drives, gameInfo, header, pickcenter and scoringPlays.
Pregame odds are pinned to the corresponding 2026 play-by-play release rows.
"""

import gzip
import json
from pathlib import Path

import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

FIX = Path(__file__).parent / "fixtures" / "period_order"
ODDS = {401858206: {"gameSpread": 24.5, "homeFavorite": False, "overUnder": 46.5, "gameSpreadAvailable": True}}


def _process(game):
    with gzip.open(FIX / f"{game}.json.gz", "rt", encoding="utf8") as f:
        summary = json.load(f)
    proc = CFBPlayProcess(gameId=game, odds_override=ODDS[game])
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return proc.plays_frame.sort("game_play_number")


def test_third_quarter_completion_precedes_the_next_snap_on_its_drive():
    df = _process(401858206)
    ids = df["id"].to_list()
    idx = ids.index(401858206878)
    assert ids[idx + 1] == 401858206654
    assert df["period"].is_sorted()
    assert df["start.adj_TimeSecsRem"][idx] == 1145
    assert df["end.yardsToEndzone"][idx] == df["start.yardsToEndzone"][idx + 1]
    assert df["home_wp_after"][idx] == pytest.approx(df["home_wp_before"][idx + 1])
