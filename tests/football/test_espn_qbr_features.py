"""Pin QBR behavior from captured ESPN games processed before the extraction."""

import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from sportsdataverse.nfl.nfl_pbp import NFLPlayProcess


def _summary(league: str, game: int) -> dict:
    path = Path(__file__).resolve().parents[1] / league / "fixtures" / f"summary_{game}.json"
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning")
def test_cfb_retains_sack_attribution_after_numbering():
    proc = CFBPlayProcess(gameId=401754598, join_participants=False)
    proc.espn_cfb_pbp(summary=_summary("cfb", 401754598))
    proc.run_processing_pipeline()
    plays = proc.plays_frame
    assert plays["game_play_number"].is_sorted()
    assert not plays["text_dupe"].any()
    sack = plays.filter(pl.col("id") == 401754598569).row(0, named=True)
    assert sack["non_fumble_sack"]
    assert sack["sack_epa"] == sack["pass_epa"] == sack["qbr_epa"]
    assert sack["sack_weight"] == sack["pass_weight"] == pytest.approx(0.6)


def test_nfl_fumble_keeps_pass_credit_and_no_sack_credit():
    proc = NFLPlayProcess(gameId=401872922, join_participants=False)
    proc.espn_nfl_pbp(summary=_summary("nfl", 401872922))
    proc.run_processing_pipeline()
    fumble = proc.plays_frame.filter(pl.col("id") == 401872922643).row(0, named=True)
    assert fumble["fumble_vec"]
    assert not fumble["non_fumble_sack"]
    assert fumble["sack_epa"] is None
    assert fumble["qbr_epa"] == fumble["pass_epa"] == -3.5
    assert fumble["pass_weight"] == pytest.approx(0.6)
