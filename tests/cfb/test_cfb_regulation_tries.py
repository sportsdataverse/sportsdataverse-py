"""Replay whole ESPN games. Captures from cfbfastR-cfb-raw/cfb/json/raw,
trimmed to the same six keys as test_cfb_pbp_offline._trimmed.
"""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess, _separate_folded_try

pytestmark = pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning")


def _process(game: int) -> pl.DataFrame:
    folder = "refiled" if game == 401636866 else "try_context"
    path = Path(__file__).parent / "fixtures" / folder / f"summary_{game}_trimmed.json.gz"
    proc = CFBPlayProcess(gameId=game, join_participants=False)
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
