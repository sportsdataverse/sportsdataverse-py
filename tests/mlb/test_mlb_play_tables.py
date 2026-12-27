"""``parse_mlb_api_runners`` / ``parse_mlb_api_pitches`` against the published MLB tables. Offline.

The expected rows are the ``mlb_runners`` and ``mlb_pitches`` releases' own rows for the same plays, which a
separate builder wrote (``tests/fixtures/mlb_api/README.md``).
"""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pandas as pd
import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.errors import SchemaDriftWarning
from sportsdataverse.mlb import parse_mlb_api_pitches, parse_mlb_api_runners
from sportsdataverse.mlb.mlb_api_parsers import parse_mlb_api_play_by_play
from tests.conftest import load_fixture

FIX = Path(__file__).parents[1] / "fixtures" / "mlb_api"
PARSERS = [parse_mlb_api_runners, parse_mlb_api_pitches]


def _load(stem: str):
    return load_fixture("mlb_api", stem)


def _release(stem: str) -> pl.DataFrame:
    # is_placeholder is a rule the release adds, not a field of the feed
    return pl.read_parquet(FIX / f"release_{stem}.parquet").drop("is_placeholder", strict=False)


@pytest.mark.parametrize(
    ("parser", "stem"), [(parse_mlb_api_runners, "runners_716390"), (parse_mlb_api_pitches, "pitches_716390")]
)
def test_live_feed_gives_the_release_rows(parser, stem):
    want = _release(stem)
    got = parser(_load("feed_plays_716390"))
    assert got.columns[: want.width] == want.columns
    assert_frame_equal(got.select(want.columns), want, check_exact=True)


def test_play_by_play_gives_the_release_runners_of_a_whole_game():
    want = _release("runners_745282")
    got = parse_mlb_api_runners(_load("play_by_play_745282"), game_pk=745282)
    assert got.height == 100
    assert_frame_equal(got.select(want.columns), want)


@pytest.mark.parametrize("parser", PARSERS)
def test_win_probability_and_play_by_play_give_the_same_rows(parser):
    got = parser(_load("win_probability_745282"), game_pk=745282)
    assert got.height > 0
    assert_frame_equal(got, parser(_load("play_by_play_745282"), game_pk=745282))


@pytest.mark.parametrize("parser", PARSERS)
def test_game_pk_is_null_unless_the_payload_or_the_caller_gives_it(parser):
    raw = _load("play_by_play_745282")
    assert parser(raw)["game_pk"].null_count() == parser(raw).height
    assert parser(_load("feed_plays_716390"), game_pk=1)["game_pk"].unique().to_list() == [1]


@pytest.mark.parametrize("parser", PARSERS)
@pytest.mark.parametrize("payload", [None, {}, [], "text", {"allPlays": []}, {"liveData": {}}])
def test_no_plays_is_zero_rows_with_the_same_columns(parser, payload):
    got = parser(payload)
    assert got.height == 0
    assert got.schema == parser(_load("feed_plays_716390")).schema


@pytest.mark.parametrize("parser", PARSERS)
def test_a_drifted_play_list_warns_and_gives_zero_rows(parser):
    feed = copy.deepcopy(_load("feed_plays_716390"))
    feed["liveData"]["plays"]["allPlays"] = ["a play"]
    with pytest.warns(SchemaDriftWarning, match=parser.__name__) as caught:
        got = parser(feed)
    assert got.height == 0 and got.width > 0
    assert caught[0].filename == __file__


@pytest.mark.parametrize("parser", PARSERS)
def test_pandas_keeps_ids_whole(parser):
    got = parser(_load("feed_plays_716390"), return_as_pandas=True)
    assert isinstance(got, pd.DataFrame)
    assert [str(got[c].dtype) for c in got.columns if c.endswith("_id")] == ["Int64", "Int64"]


def test_list_cells_are_json():
    raw = _load("play_by_play_745282")
    df = parse_mlb_api_play_by_play(raw)
    for column, field in (("runners", "runners"), ("play_events", "playEvents")):
        assert [json.loads(cell) for cell in df[column]] == [play[field] for play in raw["allPlays"]]
