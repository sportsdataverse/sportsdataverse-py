"""Contact fields on full-game arrays, separate from the sparse schema capture."""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_gamefeed as parse

FIELDS = ["hit_speed", "hit_distance", "xba", "hit_angle", "is_barrel", "hc_x", "hc_y", "launch_speed", "launch_angle"]


@pytest.mark.parametrize("game,pitches,contacts", [(745444, 304, 50), (746175, 386, 62)])
def test_batted_balls_are_a_subset_of_real_pitches(game, pitches, contacts):
    path = Path(__file__).parent / "fixtures/mlb_statcast" / f"contact-{game}.json.gz"
    payload = json.loads(gzip.decompress(path.read_bytes()))
    arrays = [payload, {"exit_velocity": payload["exit_velocity"]}]
    frames = []
    for data in arrays:
        frame = parse(data)
        backend = pl.from_pandas(parse(data, return_as_pandas=True))
        assert_frame_equal(frame, backend, check_dtypes=False, check_exact=True)
        assert frame["game_pk"].unique().to_list() == [game]
        assert frame["play_id"].n_unique() == frame.height and not frame["play_id"].null_count()
        frames.append(frame.select("play_id", *FIELDS).sort("play_id"))
    pitch, contact = frames
    assert (pitch.height, contact.height) == (pitches, contacts)
    matched = pitch.join(contact.select("play_id"), on="play_id", how="semi").sort("play_id")
    assert_frame_equal(matched, contact, check_exact=True)
    assert all(contact[key].null_count() < contacts for key in FIELDS)
    assert contact["hit_distance"].null_count() == 1
    # Agreement between two parser calls cannot detect the same loss on both.
    by_id = {row["play_id"]: row for row in payload["exit_velocity"]}
    for row in contact.iter_rows(named=True):
        captured = by_id[row["play_id"]]
        for key in FIELDS:
            value = captured.get(key)
            if value is None:
                assert row[key] is None
            else:
                assert float(row[key]) == float(value), (game, row["play_id"], key)
