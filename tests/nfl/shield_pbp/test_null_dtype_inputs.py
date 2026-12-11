"""All-null input columns: polars 2 types them ``pl.Null``, which ``.str`` and ``replace_strict`` reject.

A thin season (nfl-data's 1999-2000 backfill) or a small test game can carry ``down``, ``desc``,
``fixed_drive_result`` or a crew name null on every row. The Shield possession inputs, the shared play
flags and the SDV extras must read such a column as its typed null, not raise. (The shared possession
flags' own case is in ``tests/football/test_possession_flags.py``.)
"""

from __future__ import annotations

import gzip
import json
from functools import cache
from pathlib import Path

import polars as pl

from sportsdataverse.football.play_flags import add_play_flags
from sportsdataverse.nfl.shield_pbp.build import build_pbp
from sportsdataverse.nfl.shield_pbp.extras import add_sdv_extras
from sportsdataverse.nfl.shield_pbp.possession import add_shield_possession_flags

FIX = Path(__file__).resolve().parents[2] / "fixtures" / "nfl_shield"


@cache
def _game() -> pl.DataFrame:
    return build_pbp(json.loads(gzip.decompress((FIX / "2024_01_BAL_KC.json.gz").read_bytes())))


def test_possession_flags_read_all_null_inputs_as_typed_nulls():
    df = _game().with_columns(
        down=pl.lit(None), fixed_drive_result=pl.lit(None), timeout_team=pl.lit(None), game_half=pl.lit(None)
    )
    assert df.schema["down"] == pl.Null and df.schema["fixed_drive_result"] == pl.Null
    out = add_shield_possession_flags(df)
    assert out.height == _game().height
    # no down anywhere: only a touchdown can be a success, never yardage
    assert out.filter(pl.col("success_yards") == 1)["touchdown"].to_list() == [1] * out["success_yards"].sum()
    assert out["success_yards"].sum() > 0


def test_play_flags_read_an_all_null_down_and_text():
    frame = pl.DataFrame(
        {
            "rush": [True, True],
            "pass": [False, False],
            "yds_rushed": [5, 12],
            "start.down": [None, None],
            "start.distance": [None, None],
            "text": [None, None],
        }
    )
    assert frame.schema["start.down"] == pl.Null and frame.schema["text"] == pl.Null
    out = add_play_flags(frame)
    assert out["success_yards"].to_list() == [0, 0]  # no down, no distance: no yardage success
    assert out["explosive_yards"].to_list() == [0, 1]  # a 12-yard run is explosive whatever the down
    assert out["fake_punt"].to_list() == [0, 0]


def test_extras_read_an_all_null_desc_and_kicker():
    frame = pl.DataFrame(
        {
            "game_id": ["g", "g"],
            "desc": [None, None],
            "play_type": ["punt", "field_goal"],
            "kicker_player_name": [None, None],
            "kicker_player_id": [None, None],
        }
    )
    assert frame.schema["desc"] == pl.Null and frame.schema["kicker_player_name"] == pl.Null
    out = add_sdv_extras(frame)
    assert out.schema["penalty_declined"] == pl.Int8 and out.schema["st_formation"] == pl.String
    # no description: every text-derived extra is unknown, not 0
    assert out["penalty_declined"].null_count() == 2 and out["st_formation"].null_count() == 2
    assert out["holder_player_id"].null_count() == 2 and out["long_snapper_player_id"].null_count() == 2
