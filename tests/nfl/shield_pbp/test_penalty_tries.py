"""Replay real Shield try sequences and nflverse possession/spot observations."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
from sportsdataverse.nfl.shield_pbp.build import build_pbp
from sportsdataverse.nfl.shield_pbp.parse import parse_game

_CAPTURE = Path(__file__).parents[2] / "fixtures" / "nfl_shield" / "penalty_tries.json.gz"


def test_penalty_only_tries_keep_original_spot_and_team():
    matches = controls = 0
    for case in json.loads(gzip.decompress(_CAPTURE.read_bytes())):
        game = case["game"]
        raw = case["raw"]
        if not case["oracle"]:
            # A stub without a TD, five between-down notices, preseason,
            # and the 1999 no-play handled separately in nfl-data.
            frame = parse_game(raw, game_id=game)
            for key in case["keys"]:
                assert frame.filter(pl.col("play_id") == key)["posteam"].to_list() == [None]
                controls += 1
            continue
        frame = build_pbp(raw, game_id=game)
        for key in case["keys"]:
            row = frame.filter(pl.col("play_id") == key)
            assert row.select("posteam", "yardline_100", "extra_point_attempt", "two_point_attempt").rows() == [
                tuple(case["oracle"][str(key)])
            ], (game, key)
            assert row["penalty"].item() == 1
            matches += 1
        if game == "2015_13_BAL_MIA":
            assert frame.filter(pl.col("play_id").is_in([1788, 1816, 1860])).select(
                "posteam", "yardline_100", "two_point_attempt"
            ).rows() == [("MIA", 15, 0), ("MIA", 10, 0), ("MIA", 1, 1)]
    assert (matches, controls) == (31, 8)
