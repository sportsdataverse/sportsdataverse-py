"""Box aggregates preserve the precision and inputs of processed ESPN game frames."""

import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from sportsdataverse.nfl.nfl_pbp import NFLPlayProcess


@pytest.mark.parametrize(
    ("league", "game_id", "rate"),
    [("cfb", 401754598, 0.28125), ("nfl", 401872922, 0.25925925925925924)],
)
@pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning")
def test_box_inputs_and_precision(league, game_id, rate):
    path = Path(__file__).resolve().parents[1] / league / "fixtures" / f"summary_{game_id}.json"
    summary = json.loads(path.read_text(encoding="utf-8"))
    if league == "cfb":
        proc = CFBPlayProcess(gameId=game_id, join_participants=False)
        proc.espn_cfb_pbp(summary=summary)
    else:
        proc = NFLPlayProcess(gameId=game_id, join_participants=False)
        proc.espn_nfl_pbp(summary=summary)

    box = proc.run_processing_pipeline()["advBoxScore"]
    # A blanket Float32 cast would round these ratios to two decimals.
    assert rate in [row["havoc_total_pass_rate"] for row in box["defensive"]]
    plays = proc.plays_frame
    span = plays.head(plays.height // 2)
    # A caller may slice a game and omit columns that the box does not consume.
    expected = proc.create_box_score(span)
    actual = proc.create_box_score(span.drop("int_td"))
    assert json.dumps(actual, sort_keys=True) == json.dumps(expected, sort_keys=True)
    with pytest.raises(pl.exceptions.ColumnNotFoundError, match="completion"):
        proc.create_box_score(span.drop("completion"))
