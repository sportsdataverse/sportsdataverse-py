"""The games of a day, probable pitchers, batting orders and game information against baseballr on real games of the majors and the minors."""

from __future__ import annotations

import copy
import json
from pathlib import Path

import polars as pl
import pytest

import sportsdataverse.mlb.mlb_game_details as details
from sportsdataverse.mlb import mlb_batting_orders, mlb_game_info, mlb_game_pks, mlb_probables

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "mlb_game_details"
GAMES = [194722, 413948, 745282, 775345, 849851]
# Low-A 2008, Triple-A 2026 and Rookie ball 2026.
MINOR_LEAGUE_GAMES = [228303, 816933, 849167]
BASEBALLR = json.loads((FIX / "baseballr.json").read_text(encoding="utf-8"))
# baseballr's camel case names, and the columns whose value it writes as text.
NAMES = {"fullName": "full_name", "teamName": "team_name", "teamID": "team_id"}


def _feed(game_pk: int) -> dict:
    return json.loads((FIX / f"{game_pk}.json").read_text(encoding="utf-8"))


def _plain(value):
    """baseballr's numbers in text ("32,348", "62") as the numbers they are."""
    text = str(value).replace(",", "") if value is not None else None
    return int(text) if text is not None and text.lstrip("-").isdigit() else value


def _baseballr(game_pk: int, table: str, columns: list[str]) -> list[dict]:
    rows = [{NAMES.get(k, k): _plain(v) for k, v in row.items()} for row in BASEBALLR[str(game_pk)][table]]
    return [{c: row.get(c) for c in columns} for row in rows]


@pytest.mark.parametrize("game_pk", GAMES + MINOR_LEAGUE_GAMES)
def test_probables_match_baseballr(game_pk):
    ours = mlb_probables(feed=_feed(game_pk))
    assert ours.height == 2
    assert ours.to_dicts() == _baseballr(game_pk, "prob", ours.columns)


@pytest.mark.parametrize("game_pk", GAMES + MINOR_LEAGUE_GAMES)
@pytest.mark.parametrize(("which", "table"), [("starting", "start"), ("all", "all")])
def test_batting_orders_match_baseballr(game_pk, which, table):
    ours = mlb_batting_orders(type=which, feed=_feed(game_pk))
    assert set(ours["game_pk"]) == {game_pk}
    columns = [c for c in ours.columns if c != "game_pk"]
    assert ours.select(columns).to_dicts() == _baseballr(game_pk, table, columns)
    if which == "starting":
        assert ours.group_by("team").len()["len"].to_list() == [9, 9]


@pytest.mark.parametrize("game_pk", GAMES + MINOR_LEAGUE_GAMES)
def test_game_info_matches_baseballr(game_pk):
    ours = mlb_game_info(feed=_feed(game_pk))
    assert ours.height == 1
    assert ours.to_dicts() == _baseballr(game_pk, "info", ours.columns)
    assert ours.schema["attendance"] == pl.Int64


def test_a_game_id_reads_the_live_feed(monkeypatch):
    asked = []

    def fake(game_pk, **kwargs):
        asked.append(game_pk)
        return _feed(745282)

    monkeypatch.setattr(details, "mlb_pbp_live", fake)
    assert mlb_probables(745282)["id"].to_list() == mlb_probables(feed=_feed(745282))["id"].to_list()
    assert mlb_batting_orders(745282).height == 18 and mlb_game_info(745282).height == 1
    assert asked == [745282] * 3


def test_before_a_game_what_is_not_known_is_null():
    # A real feed with the parts MLB fills in later taken out: no lineups, officials or box score notes.
    feed = copy.deepcopy(_feed(745282))
    box = feed["liveData"]["boxscore"]
    box["officials"], box["info"] = [], []
    for side in ("away", "home"):
        box["teams"][side]["players"] = {}
    del feed["gameData"]["probablePitchers"]["home"]
    probables = mlb_probables(feed=feed)
    assert probables["id"].null_count() == 1 and probables["home_plate_id"].null_count() == 2
    assert probables["team_id"].null_count() == 0
    assert mlb_batting_orders(feed=feed).height == 0
    info = mlb_game_info(feed=feed).row(0, named=True)
    assert info["venue_name"] == "Oracle Park" and info["attendance"] is None and info["start_time"] is None


@pytest.mark.parametrize("function", [mlb_probables, mlb_batting_orders, mlb_game_info])
def test_an_empty_answer_gives_no_rows_and_every_column(function):
    empty, full = function(feed={}), function(feed=_feed(745282))
    assert empty.height == 0 and empty.schema == full.schema


@pytest.mark.parametrize("function", [mlb_probables, mlb_batting_orders, mlb_game_info])
def test_arguments(function):
    with pytest.raises(ValueError, match="game_pk"):
        function()
    assert type(function(feed=_feed(745282), return_as_pandas=True)).__module__.startswith("pandas")


def test_an_unknown_lineup_type_is_refused():
    with pytest.raises(ValueError, match="type"):
        mlb_batting_orders(type="bench", feed=_feed(745282))


def test_the_games_of_a_day_match_baseballr(monkeypatch):
    # Two games in Triple-A, two in Double-A and one that was not played.
    schedule = json.loads((FIX / "schedule_2026-07-10.json").read_text(encoding="utf-8"))
    monkeypatch.setattr(details, "mlb_schedule", lambda **kwargs: schedule)
    ours = mlb_game_pks("2026-07-10", sport_ids=[11, 12, 14, 16])
    theirs = BASEBALLR["schedule_2026-07-10"]
    assert ours["game_pk"].to_list() == [row["game_pk"] for row in theirs] and ours.height == 5
    assert ours["sport_id"].to_list()[:4] == [11, 11, 12, 12] and ours["home_parent_org_id"].null_count() == 0
    assert ours["home_score"].null_count() == 1
    compared = 0
    for name, (path, _) in details._GAME_FIELDS.items():
        if path in theirs[0]:
            assert ours[name].to_list() == [_plain(row[path]) for row in theirs], name
            compared += 1
    assert compared >= 22


def test_a_day_without_games_gives_no_rows_and_every_column(monkeypatch):
    monkeypatch.setattr(details, "mlb_schedule", lambda **kwargs: {"dates": []})
    empty = mlb_game_pks("2026-01-10")
    assert empty.height == 0 and empty.columns == list(details._GAME_FIELDS)
