"""Parity of the win probability, betting, game detail and Core v2 event tables with baseballr.

Offline on committed ESPN responses, compared with baseballr's output on the same bytes. The games
beyond the shared parity ones cover what ESPN keeps for some games only: a 2023 consensus line
(401472391), a 2026 DraftKings line (401816535) and a 2012 game without win probability (320710131).
"""

from __future__ import annotations

import copy
import gzip
import json
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from sportsdataverse.baseball import _espn_baseball_game_tables as tables
from sportsdataverse.baseball import college_baseball
from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.mlb import mlb_espn_parsed
from tests.espn_baseball_parsed._fixtures import (
    MLB_GAMES,
    assert_matches_r,
    offline_espn,  # noqa: F401 -- pytest fixture
    payload,
    r_output,
    summary_payload,
)

GAMES = [*MLB_GAMES.values(), 401472391, 401816535, 320710131]
BETTING = {
    "pickcenter": tables.PICKCENTER_SCHEMA,
    "againstTheSpread": tables.ATS_SCHEMA,
    "predictor": tables.PREDICTOR_SCHEMA,
}
#: league -> (module, event, teams, athletes of the first team)
EVENTS = {
    "mlb": (mlb_espn_parsed, 401701044, (10, 19), (33192, 32081)),
    "college_baseball": (college_baseball, 401675653, (199, 123), (54809, 52628)),
}
TEAM_CASES = [(league, team) for league, (_, _, teams, _) in EVENTS.items() for team in teams]
PLAYER_CASES = [(league, athlete) for league, (_, _, _, athletes) in EVENTS.items() for athlete in athletes]


def _call(league: str, table: str, *args: int, **kwargs: Any) -> Any:
    return getattr(EVENTS[league][0], f"espn_{league}_{table}")(*args, **kwargs)


def _json_cells(series: pl.Series) -> list[Any]:
    """A JSON list column's rows, with an object flattened and a one-item array unboxed, as jsonlite writes them."""

    def flat(value: Any) -> Any:
        if isinstance(value, dict):
            out: dict[str, Any] = {}
            for key, sub in value.items():
                sub = flat(sub)
                out |= {f"{key}.{k}": v for k, v in sub.items()} if isinstance(sub, dict) else {key: sub}
            return out
        return value[0] if isinstance(value, list) and len(value) == 1 else value

    cells = series.to_list()  # one JSON text per entry here, one per cell in baseballr's output
    rows = [json.loads(cell) if isinstance(cell, str) else [json.loads(x) for x in cell or []] for cell in cells]
    return [[flat(entry) for entry in row or []] for row in rows]


def _assert_frame(got: pl.DataFrame, stem: str, schema: dict[str, pl.DataType], *, json_columns: tuple[str, ...] = ()):
    """``got`` equals baseballr's output, or is the documented zero-row frame where baseballr has none."""
    want = r_output(stem)
    if want is None:
        assert got.height == 0 and dict(got.schema) == schema
        return
    json_columns = tuple(col for col in json_columns if col in want.columns)
    assert_matches_r(got, want, skip=json_columns)
    for col in json_columns:
        assert _json_cells(got[col]) == _json_cells(want[col]), col
    assert {col: got.schema[col] for col in got.columns} == {col: schema[col] for col in got.columns}


@pytest.mark.parametrize("game_id", GAMES)
def test_wp_matches_baseballr(offline_espn, game_id):  # noqa: F811
    got = mlb_espn_parsed.espn_mlb_wp(game_id)
    assert len(offline_espn) == 1
    _assert_frame(got, f"espn_mlb_wp__{game_id}", tables.WP_SCHEMA, json_columns=("participants",))
    assert (got.height == 0) == (game_id == 320710131)


@pytest.mark.parametrize("game_id", GAMES)
def test_betting_matches_baseballr(offline_espn, game_id):  # noqa: F811
    got = mlb_espn_parsed.espn_mlb_betting(game_id)
    assert list(got) == list(BETTING)
    assert len(offline_espn) == 1  # one request for all three
    for part, schema in BETTING.items():
        _assert_frame(
            got[part],
            f"espn_mlb_betting__{game_id}__{part}",
            schema,
            json_columns=("logos", "records", "provider_logos"),
        )


@pytest.mark.parametrize("game_id", GAMES)
def test_game_info_matches_baseballr(offline_espn, game_id):  # noqa: F811
    got = mlb_espn_parsed.espn_mlb_game_info(game_id)
    assert dict(got.schema) == tables.GAME_INFO_SCHEMA
    fields = ["left_field_umpire", "right_field_umpire"]  # baseballr has no column for them
    want = r_output(f"espn_mlb_game_info__{game_id}")
    assert want is not None
    assert_matches_r(got.drop(fields), want)
    officials = {o["position"]["displayName"]: o["displayName"] for o in _officials(game_id)}
    assert got.select(fields).row(0) == tuple(officials.get(f"{side} Field Umpire") for side in ("Left", "Right"))


def _officials(game_id: int) -> list[dict[str, Any]]:
    return summary_payload("mlb", game_id)["gameInfo"].get("officials") or []


def test_game_info_names_all_six_postseason_umpires():
    got = tables.game_info(summary_payload("mlb", MLB_GAMES["postseason"]))
    assert len(_officials(MLB_GAMES["postseason"])) == 6
    assert got.select(pl.col("^.*_umpire$")).null_count().sum_horizontal().item() == 0


@pytest.mark.parametrize("game_id", GAMES)
def test_game_probables_match_baseballr(offline_espn, game_id):  # noqa: F811
    got = mlb_espn_parsed.espn_mlb_game_probables(game_id)
    _assert_frame(got, f"espn_mlb_game_probables__{game_id}", tables.PROBABLES_SCHEMA)
    assert set(got["home_away"]) == {"home", "away"}


def test_team_odds_records_match_baseballr(offline_espn):  # noqa: F811
    got = mlb_espn_parsed.espn_mlb_team_odds_records(13, season=2026)
    _assert_frame(got, "espn_mlb_team_odds_records__13__2026", tables.ODDS_RECORDS_SCHEMA)
    # ESPN drops a past season's records: baseballr reports the 404 and returns nothing
    assert r_output("espn_mlb_team_odds_records__24__2024") is None
    with pytest.raises(NoDataError):
        mlb_espn_parsed.espn_mlb_team_odds_records(24, season=2024)


def test_team_odds_records_default_to_the_most_recent_season(offline_espn, monkeypatch):  # noqa: F811
    monkeypatch.setattr(mlb_espn_parsed, "most_recent_mlb_season", lambda: 2026)
    got = mlb_espn_parsed.espn_mlb_team_odds_records(13)
    assert got.height > 0 and got["season"].unique().to_list() == [2026]


@pytest.mark.parametrize(("league", "team"), TEAM_CASES)
def test_game_team_score_and_records_match_baseballr(offline_espn, league, team):  # noqa: F811
    event = EVENTS[league][1]
    _assert_frame(
        _call(league, "game_team_score", event, team),
        f"espn_{league}_game_team_score__{event}__{team}",
        tables.TEAM_SCORE_SCHEMA,
    )
    _assert_frame(
        _call(league, "game_team_records", event, team),
        f"espn_{league}_game_team_records__{event}__{team}",
        tables.TEAM_RECORDS_SCHEMA,
    )


@pytest.mark.parametrize(("league", "athlete"), PLAYER_CASES)
def test_game_player_box_matches_baseballr(offline_espn, league, athlete):  # noqa: F811
    _, event, (team, _), _ = EVENTS[league]
    _assert_frame(
        _call(league, "game_player_box", event, team, athlete),
        f"espn_{league}_game_player_box__{event}__{team}__{athlete}",
        tables.GAME_PLAYER_BOX_SCHEMA,
    )


@pytest.mark.parametrize(("league", "athlete"), PLAYER_CASES)
def test_game_team_roster_entry_matches_baseballr(offline_espn, league, athlete):  # noqa: F811
    _, event, (team, _), _ = EVENTS[league]
    stem = f"espn_{league}_game_team_roster_entry__{event}__{team}__{athlete}"
    if league == "college_baseball":  # ESPN answers HTTP 500 for every college player: baseballr NULL
        assert r_output(stem) is None
        with pytest.raises(AssetFetchError):
            _call(league, "game_team_roster_entry", event, team, athlete)
        return
    _assert_frame(_call(league, "game_team_roster_entry", event, team, athlete), stem, tables.ROSTER_ENTRY_SCHEMA)


@pytest.mark.parametrize("game_id", [401873124, 401873125])
def test_predictor_reads_both_sides_of_a_real_one(game_id):
    """ESPN made no predictor for any captured MLB game, so the parser runs on two NFL ones of the
    same route. baseballr keeps the away side's numbers only."""
    path = Path("tests/contracts/fixtures/raw_captures/nfl/espn/raw/2026") / f"{game_id}.json.gz"
    raw = json.loads(gzip.decompress((Path(__file__).resolve().parents[2] / path).read_bytes()))
    row = tables.predictor(raw).row(0, named=True)
    block = raw["predictor"]
    assert row == {
        "game_id": game_id,
        "home_team_id": int(block["homeTeam"]["id"]),
        "away_team_id": int(block["awayTeam"]["id"]),
        "away_team_game_projection": float(block["awayTeam"]["gameProjection"]),
        "away_team_chance_loss": None,  # not in ESPN's payload today
        "home_team_game_projection": float(block["homeTeam"]["gameProjection"]),
        "home_team_chance_loss": None,
    }


EMPTY = {
    tables.win_probability: tables.WP_SCHEMA,
    tables.pickcenter: tables.PICKCENTER_SCHEMA,
    tables.against_the_spread: tables.ATS_SCHEMA,
    tables.predictor: tables.PREDICTOR_SCHEMA,
    tables.game_info: tables.GAME_INFO_SCHEMA,
    tables.game_probables: tables.PROBABLES_SCHEMA,
    (lambda p: tables.team_odds_records(p, "mlb", 13, 2026, 0)): tables.ODDS_RECORDS_SCHEMA,
    (lambda p: tables.game_player_box(p, "mlb", 1, 2, 3, 0)): tables.GAME_PLAYER_BOX_SCHEMA,
    (lambda p: tables.game_team_score(p, "mlb", 1, 2)): tables.TEAM_SCORE_SCHEMA,
    (lambda p: tables.game_team_records(p, "mlb", 1, 2)): tables.TEAM_RECORDS_SCHEMA,
    (lambda p: tables.game_team_roster_entry(p, "mlb", 1, 2, 3)): tables.ROSTER_ENTRY_SCHEMA,
}


@pytest.mark.parametrize(("parse", "schema"), EMPTY.items())
def test_an_empty_payload_keeps_the_schema(parse, schema):
    got = parse({})
    assert got.height == 0 and dict(got.schema) == schema


def test_malformed_containers_read_as_missing():
    raw = copy.deepcopy(summary_payload("mlb", 401472391))
    raw |= {"pickcenter": "x", "againstTheSpread": 3, "predictor": [], "plays": {"a": 1}}
    raw["gameInfo"]["officials"], raw["gameInfo"]["venue"] = ["x", 1], 7
    for side in raw["header"]["competitions"][0]["competitors"]:
        side["probables"] = [None, "x"]
    for parse in (tables.pickcenter, tables.against_the_spread, tables.predictor, tables.game_probables):
        assert parse(raw).height == 0
    info = tables.game_info(raw).row(0, named=True)
    assert info["venue_id"] is None and info["home_plate_umpire"] is None and info["attendance"] is not None
    wp = tables.win_probability(raw)  # no plays to join: the probabilities stand alone
    assert wp.columns == list(tables.WP_SCHEMA)[:5] and wp.height == len(raw["winprobability"])


def test_wp_keeps_an_entry_whose_play_is_missing():
    raw = copy.deepcopy(summary_payload("mlb", MLB_GAMES["regular"]))
    want = tables.win_probability(raw)
    first = raw["winprobability"][0]["playId"]
    raw["plays"] = [play for play in raw["plays"] if play["id"] != first]
    got = tables.win_probability(raw)
    assert got.height == want.height
    assert got["text"][0] is None and got["home_win_percentage"][0] == want["home_win_percentage"][0]
    assert got["text"][1:].equals(want["text"][1:])


def test_request_urls_and_quoting(offline_espn):  # noqa: F811
    _call("mlb", "game_player_box", 401701044, 10, 33192)
    assert offline_espn == [
        "https://sports.core.api.espn.com/v2/sports/baseball/leagues/mlb/events/401701044/competitions/401701044"
        "/competitors/10/roster/33192/statistics/0"
    ]
    with pytest.raises(KeyError):  # an id with a slash or query stays one path segment
        _call("mlb", "game_team_score", "401701044", "10/../19?x=1")
    assert offline_espn[-1].endswith("/competitors/10%2F..%2F19%3Fx%3D1/score")
    assert payload(offline_espn[0])["splits"]


def test_return_as_pandas(offline_espn):  # noqa: F811
    wp = mlb_espn_parsed.espn_mlb_wp(MLB_GAMES["regular"], return_as_pandas=True)
    betting = mlb_espn_parsed.espn_mlb_betting(401472391, return_as_pandas=True)
    score = _call("college_baseball", "game_team_score", 401675653, 199, return_as_pandas=True)
    assert str(wp["play_id"].dtype).startswith("int64")
    assert str(betting["pickcenter"]["provider_id"].dtype).startswith("int64")
    assert str(score["team_id"].dtype).startswith("int64")
