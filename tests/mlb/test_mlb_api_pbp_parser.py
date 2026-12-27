"""The play-by-play table of a live feed against baseballr's ``mlb_pbp()`` on half-innings of four real games."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.dl_utils import underscore
from sportsdataverse.mlb import mlb_pbp, parse_mlb_api_pbp

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "mlb_api"
# Triple-A 2026 (tracked pitches, challenged calls), Triple-A 2019 (a reviewed play), short season 2019 (a runner
# placed on second in the tenth), MLB 1955 (no pitches).
GAMES = [816933, 587429, 578943, 137101]
BASES = {"pre_on_1b", "pre_on_2b", "pre_on_3b"}
#: What may differ from baseballr, by game: a play's review, which baseballr writes into the columns of an event's,
#: and the runner on base after a pinch runner came in, whom baseballr does not follow.
APART = {587429: "review_details_", 578943: "pre_on_2b", 137101: "pre_on_2b"}


def _feed(game_pk: int) -> dict:
    return json.loads((FIX / f"feed_half_innings_{game_pk}.json").read_text(encoding="utf-8"))


def _baseballr(game_pk: int) -> pl.DataFrame:
    df = pl.read_parquet(FIX / "baseballr_half_innings.parquet").filter(pl.col("game_pk") == str(game_pk))
    return df.rename({c: underscore(c).replace(".", "_") for c in df.columns})


def _typed(text: pl.Series, dtype: pl.DataType) -> pl.Series:
    """baseballr's column, stored as text, in the type ours has."""
    if dtype == pl.Boolean:
        return text.str.to_lowercase().replace_strict(
            {"true": True, "false": False, "1": True, "0": False}, default=None
        )
    return text.cast(pl.Float64).cast(pl.Int64) if dtype == pl.Int64 else text.cast(dtype)


@pytest.mark.parametrize("game_pk", GAMES)
def test_every_shared_column_matches_baseballr(game_pk):
    order = ["at_bat_index", "index"]
    ours = parse_mlb_api_pbp(_feed(game_pk)).sort(order)
    theirs = _baseballr(game_pk).with_columns(pl.col(order).cast(pl.Int64)).sort(order)
    assert ours.height == theirs.height > 10
    shared = [c for c in ours.columns if c in theirs.columns and c != "game_date"]
    # baseballr gives the day of the first pitch in UTC, ours is the official one.
    assert BASES <= set(shared)
    assert len(shared) > 80
    differ = []
    for name in shared:
        a, b = ours[name], _typed(theirs[name].cast(pl.Utf8), ours.schema[name])
        # baseballr rounds to four decimals.
        same = ((a - b).abs() < 1e-4) if a.dtype == pl.Float64 else (a == b)
        if not (same.fill_null(False) | (a.is_null() & b.is_null())).all():
            differ.append(name)
    assert all(name.startswith(APART.get(game_pk, "none")) for name in differ), differ


def test_the_review_of_a_play_has_its_own_columns():
    # baseballr writes the play's review into the event's columns; it is not about one event.
    ours = parse_mlb_api_pbp(_feed(587429))
    reviewed = ours.filter(pl.col("play_review_details_review_type").is_not_null())
    theirs = _baseballr(587429).filter(pl.col("review_details_review_type").is_not_null())
    assert reviewed["at_bat_index"].unique().to_list() == [14]
    assert reviewed["play_review_details_review_type"].unique().to_list() == ["MF"]
    assert reviewed["play_review_details_challenge_team_id"].unique().to_list() == [536]
    assert reviewed.height == theirs.height
    assert ours["review_details_review_type"].null_count() == ours.height


def test_a_runner_is_where_the_feed_says_he_starts_from():
    checked = 0
    for feed in map(_feed, GAMES):
        before = {(r["at_bat_index"], r["index"]): r for r in parse_mlb_api_pbp(feed).to_dicts()}
        for play in feed["liveData"]["plays"]["allPlays"]:
            for runner in play["runners"]:
                origin, start = runner["movement"].get("originBase"), runner["movement"].get("start")
                row = before.get((play["atBatIndex"], runner["details"]["playIndex"]))
                if origin and row and start == origin:
                    assert row[f"pre_on_{origin.lower()}"] == runner["details"]["runner"]["id"]
                    checked += 1
    assert checked >= 10


def test_a_runner_placed_in_extra_innings_and_his_pinch_runner_are_on_second():
    rows = parse_mlb_api_pbp(_feed(578943)).filter(pl.col("at_bat_index") == 80)
    pitches = rows.filter(pl.col("is_pitch"))
    placed = rows.filter(pl.col("details_event_type") == "runner_placed")["player_id"].item()
    substitute = rows.filter(pl.col("details_event_type") == "offensive_substitution")
    assert substitute["replaced_player_id"].item() == placed
    assert pitches["pre_on_2b"].unique().to_list() == [substitute["player_id"].item()]
    assert pitches["pre_on_1b"].null_count() == pitches.height


def test_the_level_and_the_parent_club_come_with_each_row():
    row = parse_mlb_api_pbp(_feed(816933)).row(0, named=True)
    assert (row["home_level_id"], row["home_level_name"]) == (11, "Triple-A")
    assert row["home_parent_org_name"] and row["away_parent_org_id"]
    assert {row["batting_team"], row["fielding_team"]} == {row["home_team"], row["away_team"]}
    old = parse_mlb_api_pbp(_feed(137101))
    assert old["home_level_id"].unique().to_list() == [1]
    assert old["pitch_data_start_speed"].null_count() == old.height


def test_no_plays_gives_no_rows_and_every_column():
    full = parse_mlb_api_pbp(_feed(816933))
    for payload in ({}, None, [], {"liveData": {"plays": {"allPlays": []}}}):
        empty = parse_mlb_api_pbp(payload)
        assert empty.height == 0 and empty.schema == full.schema
    assert type(parse_mlb_api_pbp(_feed(816933), return_as_pandas=True)).__module__.startswith("pandas")


def test_mlb_pbp_returns_the_table(monkeypatch):
    monkeypatch.setattr("sportsdataverse.mlb.mlb_api._get", lambda *args, **kwargs: _feed(816933))
    assert mlb_pbp(game_pk=816933).equals(parse_mlb_api_pbp(_feed(816933)))
