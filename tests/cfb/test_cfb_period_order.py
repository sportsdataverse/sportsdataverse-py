"""Real 2026 summaries from sportsdataverse/cfbfastR-cfb-raw@68a3a9f41c, cfb/json/raw.

Captures retain boxscore, drives, gameInfo, header, pickcenter and scoringPlays.
Pregame odds are pinned to the corresponding 2026 play-by-play release rows.
"""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess, _restore_late_quarter_rows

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


def test_same_drive_clock_tie_is_indivisible():
    # Projection of 401856672 in ESPN ID order, clocks in regulation seconds
    # remaining. Both punt return entries on drive 16 are at Q2 8:08.
    rows = pl.DataFrame(
        {
            "id": [401856672280, 401856672403, 401856672757, 401856672770],
            "season": [2026] * 4,
            "period.number": [2, 3, 2, 2],
            "drive.id": ["40185667216", "40185667224", "40185667216", "40185667216"],
            "drive.start.period.number": [2, 3, 2, 2],
            "drive.end.period.number": [2, 3, 2, 2],
            "start.adj_TimeSecsRem": [2292, 1795, 2288, 2288],
        }
    )
    assert _restore_late_quarter_rows(rows).equals(rows)
