"""ESPN summaries from nfl-raw@0b7c99bd, with drives and game context.

trailing_stoppages.parquet projects the last four rows of 400791625 and
last three of 401326436 from NFLPlayProcess at beda69f59ba, join_participants
disabled. Only inputs to the naive win probability calculation are retained.
"""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl import NFLPlayProcess


def test_ginn_touchdown_and_try_reach_the_kickoff():
    capture = Path(__file__).parent / "fixtures" / "summary_400791707_trimmed.json.gz"
    with gzip.open(capture, "rt", encoding="utf8") as fh:
        summary = json.load(fh)
    proc = NFLPlayProcess(gameId=400791707, join_participants=False)
    proc.espn_nfl_pbp(summary=summary)
    proc.run_processing_pipeline()
    rows = proc.plays_frame.filter(pl.col("id").is_in([4007917071455, 4007917071585]))
    td, kick = rows.to_dicts()
    assert td["td_play"] and td["pass_td"] and td["scoringPlay"]
    assert (td["start.homeScore"], td["end.homeScore"], kick["start.homeScore"]) == (14, 21, 21)
    assert td["EPA"] == pytest.approx(7 - td["EP_start"])
    assert td["home_wp_after"] == pytest.approx(kick["home_wp_before"])


@pytest.mark.parametrize("game", [400791625, 401326436])
def test_terminal_naive_wp_skips_trailing_stoppages(game):
    path = Path(__file__).parent / "fixtures" / "trailing_stoppages.parquet"
    frame = pl.read_parquet(path).filter(pl.col("game_id") == game)
    proc = NFLPlayProcess(gameId=game, join_participants=False)
    out = proc._NFLPlayProcess__add_naive_wp_cols(frame)
    # Both games ended with the winning team running out the clock.
    assert out["wp_after_naive"][1] == 1.0
    # The 2021 interception changes possession, so compare in the home frame.
    assert out["home_wp_after_naive"][0] == pytest.approx(out["home_wp_before_naive"][1])
    assert out["wpa_naive"][2:].to_list() == [0.0] * (frame.height - 2)


def test_team_safety_is_not_retyped_as_a_field_goal():
    capture = Path(__file__).parent / "fixtures" / "summary_401671697_trimmed.json.gz"
    with gzip.open(capture, "rt", encoding="utf8") as fh:
        summary = json.load(fh)
    proc = NFLPlayProcess(gameId=401671697, join_participants=False)
    proc.espn_nfl_pbp(summary=summary)
    proc.run_processing_pipeline()
    safety = proc.plays_frame.filter(pl.col("id") == 4016716971348).row(0, named=True)
    assert safety["type.text"] == "Safety" and safety["safety"]
    assert not safety["fg_attempt"]
    assert safety["end.awayScore"] - safety["start.awayScore"] == 2
    assert safety["EPA"] == pytest.approx(-2 - safety["EP_start"])
