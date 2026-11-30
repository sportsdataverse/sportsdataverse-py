"""Parity of the ESPN baseball team and player box scores with baseballr.

Each function runs offline on committed ESPN responses (``offline_espn``) and is compared with
baseballr's output on the same bytes (``tests/fixtures/espn_baseball_parsed/r/``): MLB and college,
a regular-season, a postseason and an extra-inning game each, plus a college game ESPN keeps no
box score for.
"""

from __future__ import annotations

import polars as pl
import pytest

from sportsdataverse.baseball._espn_baseball_parsed import (
    PLAYER_BOX_SCHEMA,
    TEAM_BOX_SCHEMA,
    _janitor_name,
    _janitor_names,
)
from sportsdataverse.baseball.college_baseball import (
    espn_college_baseball_player_box,
    espn_college_baseball_team_box,
)
from sportsdataverse.mlb import (
    espn_mlb_player_box,
    espn_mlb_team_box,
    helper_espn_mlb_player_box,
    helper_espn_mlb_team_box,
)
from tests.espn_baseball_parsed._fixtures import (
    COLLEGE_GAMES,
    MLB_GAMES,
    assert_matches_r,
    offline_espn,  # noqa: F401 -- pytest fixture
    r_output,
    summary_payload,
)

CASES = [("mlb", kind, gid) for kind, gid in MLB_GAMES.items()] + [
    ("college_baseball", kind, gid) for kind, gid in COLLEGE_GAMES.items()
]
FUNCS = {
    ("mlb", "team_box"): espn_mlb_team_box,
    ("mlb", "player_box"): espn_mlb_player_box,
    ("college_baseball", "team_box"): espn_college_baseball_team_box,
    ("college_baseball", "player_box"): espn_college_baseball_player_box,
}
IDS = ("game_id", "team_id", "athlete_id", "opponent_team_id")


@pytest.mark.parametrize("table", ["team_box", "player_box"])
@pytest.mark.parametrize(("league", "kind", "game_id"), CASES, ids=[f"{c[0]}-{c[1]}" for c in CASES])
def test_matches_baseballr(offline_espn, league, kind, game_id, table):  # noqa: F811
    got = FUNCS[(league, table)](game_id)
    assert len(offline_espn) == 1  # one summary request
    want = r_output(f"espn_{league}_{table}__{game_id}")
    if want is None:
        # baseballr returns NULL for a game ESPN lists no athletes for; sdv-py returns the
        # documented columns with no rows.
        assert (league, kind, table) == ("college_baseball", "sparse", "player_box")
        assert got.height == 0
        assert dict(got.schema) == PLAYER_BOX_SCHEMA
        return
    assert want.height > 0
    assert_matches_r(got, want)


@pytest.mark.parametrize(("league", "kind", "game_id"), CASES, ids=[f"{c[0]}-{c[1]}" for c in CASES])
def test_dtypes(offline_espn, league, kind, game_id):  # noqa: F811
    for table, schema in (("team_box", TEAM_BOX_SCHEMA), ("player_box", PLAYER_BOX_SCHEMA)):
        got = FUNCS[(league, table)](game_id)
        for col, dtype in schema.items():
            assert got.schema[col] == dtype, (table, col)
        for col in got.columns:
            if col in IDS:
                assert got.schema[col] == pl.Int64
            elif col not in schema:
                assert got.schema[col] == pl.String, (table, col)  # payload-driven stat columns


def test_team_box_values_against_the_payload():
    payload = summary_payload("mlb", MLB_GAMES["extra"])
    box = helper_espn_mlb_team_box(payload)
    comp = payload["header"]["competitions"][0]
    by_id = {int(c["id"]): c for c in comp["competitors"]}
    assert box["team_id"].to_list() == [int(t["team"]["id"]) for t in payload["boxscore"]["teams"]]
    for row in box.iter_rows(named=True):
        competitor = by_id[row["team_id"]]
        assert row["team_score"] == int(competitor["score"])
        assert row["home_away"] == competitor["homeAway"]
        assert row["team_winner"] is competitor["winner"]
        assert row["opponent_team_id"] != row["team_id"]
        assert row["opponent_team_score"] == int(by_id[row["opponent_team_id"]]["score"])
    batting = {s["name"]: s["displayValue"] for s in payload["boxscore"]["teams"][0]["statistics"][0]["stats"]}
    assert box["batting_hits"][0] == batting["hits"]
    # first pitch 2024-06-17 18:40 US/Eastern (22:40 UTC)
    assert str(box["game_date"][0]) == "2024-06-17"
    assert box["game_date_time"][0].hour == 18


def test_player_box_two_way_rows_and_sides():
    box = helper_espn_mlb_player_box(summary_payload("mlb", MLB_GAMES["postseason"]))
    assert set(box["stat_group"].unique()) == {"batting", "pitching"}
    batting = box.filter(pl.col("stat_group") == "batting")
    pitching = box.filter(pl.col("stat_group") == "pitching")
    assert batting["ip"].null_count() == batting.height
    assert pitching["ab"].null_count() == pitching.height
    assert batting["bat_order"].drop_nulls().is_between(1, 9).all()
    assert batting.filter(pl.col("starter") == True).height == 18


def test_helpers_take_response_text():
    import json

    payload = summary_payload("mlb", MLB_GAMES["regular"])
    assert helper_espn_mlb_team_box(json.dumps(payload)).equals(helper_espn_mlb_team_box(payload))


@pytest.mark.parametrize("payload", [{}, {"boxscore": {}}, {"boxscore": {"teams": [], "players": []}}, None])
def test_empty_payloads_keep_the_schema(payload):
    team = helper_espn_mlb_team_box(payload)
    player = helper_espn_mlb_player_box(payload)
    assert team.height == 0 and dict(team.schema) == TEAM_BOX_SCHEMA
    assert player.height == 0 and dict(player.schema) == PLAYER_BOX_SCHEMA


def test_return_as_pandas_keeps_integer_ids(offline_espn):  # noqa: F811
    pdf = espn_mlb_player_box(MLB_GAMES["regular"], return_as_pandas=True)
    assert str(pdf["athlete_id"].dtype).startswith("int64")
    assert str(pdf["team_id"].dtype).startswith("int64")


@pytest.mark.parametrize(
    ("raw", "clean"),
    [
        ("H-AB", "h_ab"),
        ("#P", "number_p"),
        ("PC-ST", "pc_st"),
        ("batting_RBIs", "batting_rb_is"),
        ("batting_GIDPs", "batting_gid_ps"),
        ("batting_runsCreatedPer27Outs", "batting_runs_created_per27outs"),
        ("fielding_catcherERA", "fielding_catcher_era"),
        ("fielding_defWARBR", "fielding_def_warbr"),
        ("win%", "win_percent"),
    ],
)
def test_janitor_names(raw, clean):
    assert _janitor_name(raw) == clean


def test_janitor_dedupes_like_r():
    assert _janitor_names(["H", "h", "H"]) == ["h", "h_2", "h_3"]
