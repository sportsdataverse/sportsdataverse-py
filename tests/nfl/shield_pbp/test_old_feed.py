"""The 1999-2004 Shield feed's shapes, checked against nflverse's own rows.

nflverse takes 1999-2002 from an older NFL feed, so its kick types, clock and time-of-day formats differ there, and
the 2001-2004 Shield feed leaves extra points ``UNSPECIFIED``. Oracle: ``old_feed_nflverse.parquet`` (nflverse pbp).
"""

from __future__ import annotations

import gzip
import json
from functools import lru_cache
from pathlib import Path

import polars as pl
import pytest
from sportsdataverse.nfl.shield_pbp.build import build_pbp

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "nfl_shield"
GAMES = ("1999_05_DAL_PHI", "2002_16_PHI_DAL", "2002_16_STL_SEA", "2003_19_CAR_STL")
COLUMNS = (
    "play_type",
    "play_type_nfl",
    "special_teams_play",
    "time",
    "time_of_day",
    "quarter_end",
    "side_of_field",
    "yrdln",
    "qb_kneel",
    "qb_spike",
)
# Where nflverse has no value: 1999's feed type and flag, a play_type it leaves empty on a stat play with a penalty,
# and the yard line it writes on a quarter's END rows.
_KNOWN = {
    ("1999_05_DAL_PHI", "play_type"): [1354, 1466, 3001],
    ("1999_05_DAL_PHI", "side_of_field"): [859, 1985, 2859, 4191],
    ("1999_05_DAL_PHI", "yrdln"): [859, 1985, 2859, 4191],
    # an extra point wiped out by a penalty, still flagged by nflverse
    ("2002_16_PHI_DAL", "special_teams_play"): [2379],
}


@lru_cache(maxsize=None)
def _joined(game_id: str) -> pl.DataFrame:
    with gzip.open(FIXTURES / f"{game_id}.json.gz", "rt", encoding="utf-8") as fh:
        ours = build_pbp(json.load(fh)).with_columns(pl.col("play_id").cast(pl.Int64))
    theirs = pl.read_parquet(FIXTURES / "old_feed_nflverse.parquet").filter(pl.col("game_id") == game_id)
    joined = ours.select("play_id", "desc", "shield_play_type", *COLUMNS).join(
        theirs.drop("game_id"), on="play_id", suffix="_nv"
    )
    assert joined.height >= 0.97 * ours.height
    return joined


@pytest.mark.parametrize("game_id", GAMES)
@pytest.mark.parametrize("column", COLUMNS)
def test_matches_nflverse(game_id, column):
    df = _joined(game_id)
    if game_id.startswith("1999") and column in ("play_type_nfl", "special_teams_play"):
        assert df[f"{column}_nv"].null_count() == df.height
        return
    ours, theirs = pl.col(column), pl.col(f"{column}_nv")
    if df.schema[column].is_numeric():
        theirs = theirs.cast(df.schema[column])
    diff = df.filter(ours.ne_missing(theirs))["play_id"].to_list()
    assert diff == _KNOWN.get((game_id, column), [])


def test_snap_gaps_read_the_bare_time_of_day():
    """The gaps come from ``time_of_day``, which has no date through 2002."""
    with gzip.open(FIXTURES / "2002_16_STL_SEA.json.gz", "rt", encoding="utf-8") as fh:
        gaps = build_pbp(json.load(fh))["secs_since_prev_snap"].drop_nulls()
    assert (len(gaps), gaps.median()) == (111, 41.0)
