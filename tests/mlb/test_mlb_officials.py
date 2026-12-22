"""``mlb_game_officials`` / ``parse_mlb_api_officials`` on real StatsAPI payloads. Offline.

The expected crews are the payload's own ``Umpires`` box-score note, a second record of the same fact:
``HP: Mike Winters. 1B: Mark Carlson. ...``.
"""

from __future__ import annotations

import re

import pandas as pd
import polars as pl
import pytest

from sportsdataverse.errors import SchemaDriftWarning
from sportsdataverse.mlb import mlb_api_extra, mlb_game_officials, parse_mlb_api_officials
from tests.conftest import load_fixture

SCHEMA = {"game_pk": pl.Int64, "official_id": pl.Int64, "official_name": pl.Utf8, "official_position": pl.Utf8}
POSITIONS = {
    "HP": "Home Plate",
    "1B": "First Base",
    "2B": "Second Base",
    "3B": "Third Base",
    "LF": "Left Field",
    "RF": "Right Field",
}


def _load(stem: str) -> dict:
    return load_fixture("mlb_api", stem)


def _crew_in_the_note(box: dict) -> dict[str, str]:
    note = next(i["value"] for i in box["info"] if i["label"] == "Umpires")
    return {
        POSITIONS[pos]: name for pos, name in re.findall(r"(HP|1B|2B|3B|LF|RF): (.+?)\. ?(?=HP|1B|2B|3B|LF|RF|$)", note)
    }


@pytest.mark.parametrize(
    ("game_pk", "n"),
    [(446251, 6), (194639, 1)],
    ids=["2015 division series, six umpires", "1988, one umpire on record"],
)
def test_live_feed_crew_matches_the_box_score_note(game_pk, n):
    feed = _load(f"feed_officials_{game_pk}")
    df = parse_mlb_api_officials(feed)
    assert df.schema == SCHEMA
    assert df.height == n
    assert df["game_pk"].unique().to_list() == [game_pk]
    assert dict(df.select("official_position", "official_name").iter_rows()) == _crew_in_the_note(
        feed["liveData"]["boxscore"]
    )


def test_boxscore_crew_matches_the_box_score_note():
    box = _load("boxscore_745282")
    df = parse_mlb_api_officials(box, game_pk=745282)
    assert df.schema == SCHEMA
    assert dict(df.select("official_position", "official_name").iter_rows()) == _crew_in_the_note(box)
    assert df.row(0) == (745282, 483569, "Vic Carapazza", "Home Plate")
    # A boxscore does not say which game it is.
    assert parse_mlb_api_officials(box)["game_pk"].to_list() == [None] * 4


def test_wrapper_reads_the_boxscore_and_stamps_the_game(monkeypatch):
    paths = []
    box = _load("boxscore_745282")
    monkeypatch.setattr(mlb_api_extra, "_get", lambda path, params=None, **kw: paths.append(path) or box)
    df = mlb_game_officials(745282)
    assert paths == ["/api/v1/game/745282/boxscore"]
    assert df["game_pk"].to_list() == [745282] * 4
    assert mlb_game_officials(745282, return_parsed=False) is box


def test_pandas_keeps_integer_ids():
    df = parse_mlb_api_officials(_load("boxscore_745282"), return_as_pandas=True)
    assert isinstance(df, pd.DataFrame)
    assert str(df["official_id"].dtype) == "Int64"


@pytest.mark.parametrize("payload", [{}, None, {"officials": []}, {"liveData": {"boxscore": {}}}])
def test_no_crew_is_zero_rows_with_the_schema(payload):
    df = parse_mlb_api_officials(payload)
    assert df.height == 0
    assert df.schema == SCHEMA


@pytest.mark.parametrize("officials", [["Vic Carapazza"], {"official": {"id": 1}}])
def test_changed_shape_warns_and_gives_zero_rows(officials):
    with pytest.warns(SchemaDriftWarning, match="parse_mlb_api_officials"):
        df = parse_mlb_api_officials({"officials": officials})
    assert df.height == 0
    assert df.schema == SCHEMA


def test_a_text_id_keeps_the_row_and_warns():
    officials = [{"official": {"id": "umpire-1", "fullName": "A"}, "officialType": "Home Plate"}]
    with pytest.warns(SchemaDriftWarning, match="official_id"):
        df = parse_mlb_api_officials({"officials": officials})
    assert df["official_id"].to_list() == ["umpire-1"]
