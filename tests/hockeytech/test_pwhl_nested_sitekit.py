"""PWHL views whose SiteKit value WRAPS the records, run on real captures.

``modulekit`` answers ``transactions``, ``brackets`` and ``player`` (category
``gamebygame``) with a dict around the record list -- ``{"transactions": [...]}``,
``{"rounds": [{"matchups": [...]}]}``, ``{"games": [...]}`` -- not a bare list. The
generic flat parser iterated that dict's KEYS and raised ``TypeError`` on every
real payload; the old tests only fed it ``None``.
"""

from __future__ import annotations

import pandas as pd
import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.hockeytech._parsers import parse_player_game_log
from sportsdataverse.pwhl import pwhl_api
from tests.conftest import load_fixture
from tools.codegen import generate


def _serve(monkeypatch, stem: str) -> None:
    monkeypatch.setattr(pwhl_api, "hockeytech_api", lambda *a, **k: load_fixture("hockeytech", stem))


def test_player_stats_preserve_season_totals_in_both_backends(monkeypatch):
    """The captured totals have numeric season IDs and omit team IDs."""
    stem = "pwhl_player_stats_27"
    _serve(monkeypatch, stem)
    player = load_fixture("hockeytech", stem)["SiteKit"]["Player"]
    rows = [row for stage in ("regular", "exhibition", "playoff") for row in player[stage]]
    assert {type(row["season_id"]) for row in rows} == {int, str}
    stats = pwhl_api.pwhl_player_stats(27)
    pandas = pwhl_api.pwhl_player_stats(27, True)
    assert_frame_equal(stats, pl.from_pandas(pandas), check_dtypes=False)
    for key in ("season_id", "team_id"):
        assert stats.schema[key] == pl.Int64
        assert str(pandas[key].dtype) == "Int64"
        assert stats[key].to_list() == [int(row[key]) if row.get(key) is not None else None for row in rows]
    assert stats["shooting_percentage"].to_list() == [row.get("shooting_percentage") for row in rows]


def test_transactions_one_row_per_transaction(monkeypatch):
    _serve(monkeypatch, "pwhl_transactions")
    df = pwhl_api.pwhl_transactions()
    assert_frame_equal(df, pl.from_pandas(pwhl_api.pwhl_transactions(True)), check_dtypes=False)
    assert df.height == 20  # the page the capture holds (num_results=171 is the league total)
    for col in ("transaction_date", "player_id", "player_name", "team_id", "team_name", "ttype_text"):
        assert col in df.columns


def test_playoff_bracket_one_row_per_series(monkeypatch):
    _serve(monkeypatch, "pwhl_brackets_9")
    df = pwhl_api.pwhl_playoff_bracket(season_id=9)
    assert df.height == 3  # 2 semifinals + the final
    for col in ("round", "round_name", "series_letter", "team1", "team2", "team1_wins", "team2_wins", "winner"):
        assert col in df.columns


def test_playoff_bracket_columns_match_the_documented_table(monkeypatch):
    """The committed returns table lists what the function gives on the captured bracket, in order."""
    _serve(monkeypatch, "pwhl_brackets_9")
    df = pwhl_api.pwhl_playoff_bracket(season_id=9)
    documented = generate._autodoc_return_columns("pwhl", "pwhl_playoff_bracket")
    kinds = {pl.Int64: "integer", pl.String: "character", pl.List: "list"}
    assert [(c["name"], c["type"]) for c in documented] == [
        (name, kinds[dtype.base_type()]) for name, dtype in df.schema.items()
    ]


@pytest.mark.parametrize(
    ("player", "stem"),
    [(27, "pwhl_player_gamebygame_27_5"), (12, "pwhl_player_gamebygame"), (12, "pwhl_player_gamebygame_12_dec2026")],
)
def test_game_log_parser_and_reader_agree_in_both_backends(monkeypatch, player, stem):
    _serve(monkeypatch, stem)
    payload = load_fixture("hockeytech", stem)
    events = payload["SiteKit"]["Player"]["games"]
    frame = pwhl_api.pwhl_player_game_log(player)
    pandas = pwhl_api.pwhl_player_game_log(player, return_as_pandas=True)
    assert isinstance(frame, pl.DataFrame)
    assert isinstance(pandas, pd.DataFrame)
    assert_frame_equal(frame, parse_player_game_log(payload, False))
    pd.testing.assert_frame_equal(pandas, parse_player_game_log(payload, True))
    assert frame.height == len(events)
    assert frame.columns == list(pandas.columns)
    if events:
        assert frame["id"].to_list() == [int(game["id"]) for game in events]
        raw = [game["shooting_percentage"] for game in events]
        expected = [str(value) for value in raw] if player == 12 else raw
        assert frame["shooting_percentage"].to_list() == pandas["shooting_percentage"].tolist() == expected
        assert frame.schema["shooting_percentage"] == (pl.String if player == 12 else pl.Int64)
        assert frame["date_played"].to_list() == [game["date_played"] for game in events]
    assert_frame_equal(frame, pl.from_pandas(pandas), check_dtypes=False)


def test_player_game_log_one_row_per_game(monkeypatch):
    _serve(monkeypatch, "pwhl_player_gamebygame_27_5")
    df = pwhl_api.pwhl_player_game_log(27)
    assert df.height == 5
    for col in ("id", "date_played", "home_team_code", "visiting_team_code", "goals", "assists", "points"):
        assert col in df.columns


@pytest.mark.parametrize(
    ("fn", "stem", "args"),
    [
        ("pwhl_player_game_log", "pwhl_player_gamebygame", (12,)),  # real reply with "games": []
    ],
)
def test_a_real_empty_record_list_is_a_zero_row_frame(monkeypatch, fn, stem, args):
    _serve(monkeypatch, stem)
    assert getattr(pwhl_api, fn)(*args).height == 0


def test_a_column_the_feed_mixes_int_and_str_in_becomes_strings():
    """The gamebygame view ships ``plus_minus`` as 0 in one row and "1" in the next; pyarrow
    refused the object column outright (ArrowInvalid)."""
    from sportsdataverse.hockeytech import _parsers as P

    df = P._to_frame([{"plus_minus": 0, "goals": "1"}, {"plus_minus": "1", "goals": "0"}], False)
    assert df["plus_minus"].to_list() == ["0", "1"]
    assert df["goals"].to_list() == ["1", "0"]
