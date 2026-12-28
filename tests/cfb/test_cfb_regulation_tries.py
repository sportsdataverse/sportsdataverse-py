"""Replay whole ESPN games. Captures from cfbfastR-cfb-raw/cfb/json/raw,
trimmed to the same six keys as test_cfb_pbp_offline._trimmed.
"""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess, _separate_folded_try
from sportsdataverse.errors import DefaultOddsWarning
from tests.cfb._captured_odds import captured_odds


def _process(game: int) -> pl.DataFrame:
    folder = "refiled" if game == 401636866 else "try_context"
    path = Path(__file__).parent / "fixtures" / folder / f"summary_{game}_trimmed.json.gz"
    proc = CFBPlayProcess(gameId=game, join_participants=False)
    # This capture has a spread but lacks the total. Require that warning only.
    odds = (
        pytest.warns(
            DefaultOddsWarning,
            match=r"^CFB game 400945252: no pregame total is available \(odds_source='summary_pickcenter'\)",
        )
        if game == 400945252
        else captured_odds(game, has_market=game == 332782638)
    )
    with odds:
        proc.espn_cfb_pbp(summary=json.loads(gzip.decompress(path.read_bytes())))
        proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return pl.from_dicts(proc.plays_json, infer_schema_length=None)


@pytest.mark.parametrize(
    ("game", "keys", "kind"),
    [
        (401636866, [401636866104865702], "Two-Point Conversion Good"),
        (401644727, [401644727101909702, 401644727103899002], "Two-Point Conversion Missed"),
    ],
)
def test_copy_is_a_try_with_no_second_score(game, keys, kind):
    plays = _process(game)
    attempts = plays.filter(pl.col("two_point_attempt"))
    assert attempts["play_id"].to_list() == keys
    assert attempts["type.text"].to_list() == [kind] * len(keys)
    assert attempts["start.down"].to_list() == [0] * len(keys)
    assert attempts["EPA"].to_list() == [0.0] * len(keys)
    assert not attempts["pass"].any() and not attempts["rush"].any()
    if game == 401636866:
        assert attempts["two_point_pass"].to_list() == [True]
        assert plays.select("homeScore", "awayScore").row(-1) == (34, 35)
    else:
        assert attempts["two_point_rush"].to_list() == [True, False]
        assert attempts["two_point_pass"].to_list() == [False, True]


def test_penalties_in_sequence_do_not_create_scrimmage_epa():
    plays = _process(400945252)
    paired = plays.filter(pl.col("play_id").is_in([400945252103988203, 400945252103988204]))
    assert paired["penalty_assessed_on_kickoff"].to_list() == [True, True]
    assert paired["EPA"].to_list() == [0.0, 0.0]
    other = plays.filter(pl.col("play_id") == 400945252103849907)
    assert other["penalty_assessed_on_kickoff"].to_list() == [False]


def test_partial_context_is_not_proof_of_a_conversion():
    path = Path(__file__).parent / "fixtures" / "try_context" / "try_window.parquet"
    window = pl.read_parquet(path)
    assert _separate_folded_try(window)["type.text"][1] == "Two-Point Conversion Good"
    for partial in (
        window.head(2),
        window.tail(2),
        window.drop("start.team.id"),
        window.with_columns(pl.col("start.team.id").shift(1)),
        window.with_columns(pl.col("text").shift(1)),
    ):
        assert _separate_folded_try(partial).equals(partial)


def test_punt_fumble_touchdown_filed_as_its_kick_inherits_fourth_down():
    plays = _process(332782638)
    punt = plays.filter(pl.col("play_id") == 332782638134)
    assert punt.select("type.text", "start.down", "start.distance", "start.yardsToEndzone").rows() == [
        ("Punt Team Fumble Recovery Touchdown", 4, 7, 61)
    ]


def test_2013_standalone_extra_points_keep_their_no_down_sentinel():
    raw = Path(__file__).parent / "fixtures" / "summary_332570254.json"
    proc = CFBPlayProcess(gameId=332570254, join_participants=False)
    with captured_odds(332570254, has_market=True):
        proc.espn_cfb_pbp(summary=json.loads(raw.read_bytes()))
        proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    plays = proc.plays_frame
    tries = plays.filter(pl.col("type.text").is_in(["Extra Point Good", "Extra Point Missed"]))
    assert tries.height > 0 and (tries["start.down"] == -1).all()
    assert tries["EP_start"].to_list() == pytest.approx([0.92] * tries.height)


def test_same_try_text_after_a_new_touchdown_counts_again():
    path = Path(__file__).parent / "fixtures" / "try_context" / "try_window.parquet"
    window = _separate_folded_try(pl.read_parquet(path)).with_columns(
        (pl.col("type.text") == "Rushing Touchdown").alias("td_play"), pl.lit(2024).alias("season")
    )
    proc = CFBPlayProcess(gameId=401636866, join_participants=False)
    # Replay the captured sequence twice, then repeat the vendor copy after kickoff.
    sequence = pl.concat([window, window, window.slice(1, 1)])
    result = proc._CFBPlayProcess__add_two_point_cols(sequence)
    assert result["two_point_attempt"].to_list() == [False, True, False, False, True, False, False]
