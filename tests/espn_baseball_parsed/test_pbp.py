"""Parity of the ESPN baseball play-by-play and ``game_all`` with baseballr.

Offline on committed ESPN responses, compared with baseballr's output on the same bytes: MLB and
college, regular-season, postseason and extra-inning games, and a college game ESPN keeps no plays
for. baseballr's play-by-play helper gets the team records wrong (and, for an away-first header,
the home logo); those columns are asserted against the payload instead.
"""

from __future__ import annotations

import gzip
import json

import polars as pl
import pytest

from sportsdataverse.baseball._espn_baseball_parsed import PBP_SCHEMA, PLAYER_BOX_SCHEMA
from sportsdataverse.baseball.college_baseball import (
    espn_college_baseball_game_all,
    espn_college_baseball_pbp,
    espn_college_baseball_player_box,
    espn_college_baseball_team_box,
)
from sportsdataverse.mlb import (
    espn_mlb_game_all,
    espn_mlb_pbp,
    espn_mlb_player_box,
    espn_mlb_team_box,
    helper_espn_mlb_pbp,
)
from tests.espn_baseball_parsed._fixtures import (
    COLLEGE_GAMES,
    FIXTURES,
    MLB_GAMES,
    assert_matches_r,
    offline_espn,  # noqa: F401 -- pytest fixture
    r_output,
    summary_payload,
)

CASES = [("mlb", kind, gid) for kind, gid in MLB_GAMES.items()] + [
    ("college_baseball", kind, gid) for kind, gid in COLLEGE_GAMES.items()
]
IDS = [f"{c[0]}-{c[1]}" for c in CASES]
PBP = {"mlb": espn_mlb_pbp, "college_baseball": espn_college_baseball_pbp}
GAME_ALL = {"mlb": espn_mlb_game_all, "college_baseball": espn_college_baseball_game_all}
BOXES = {
    "mlb": (espn_mlb_team_box, espn_mlb_player_box),
    "college_baseball": (espn_college_baseball_team_box, espn_college_baseball_player_box),
}
# baseballr reads the second team's record from the first team's record list (R/espn_mlb_data.R:2900-2903,
# 3031-3034): the away record is the home team's home record when the home team is listed first.
R_WRONG = ("away_team_record",)


def _records(payload: dict) -> dict[str, str]:
    """Each side's overall record from the summary header (its first record entry)."""
    comps = payload["header"]["competitions"][0]["competitors"]
    return {c["homeAway"]: c["record"][0]["summary"] for c in comps}


@pytest.mark.parametrize(("league", "kind", "game_id"), CASES, ids=IDS)
def test_pbp_matches_baseballr(offline_espn, league, kind, game_id):  # noqa: F811
    got = PBP[league](game_id)
    assert len(offline_espn) == 1
    want = r_output(f"espn_{league}_pbp__{game_id}")
    if want is None:
        assert kind == "sparse"  # ESPN keeps no plays for it: baseballr NULL, sdv-py the documented columns
        assert got.height == 0 and dict(got.schema) == PBP_SCHEMA
        return
    assert_matches_r(got, want, skip=R_WRONG)
    records = _records(summary_payload(league, game_id))
    assert got["home_team_record"].unique().to_list() == [records["home"]]
    assert got["away_team_record"].unique().to_list() == [records["away"]]
    assert want["away_team_record"][0] != records["away"]  # the R bug, so a fix there shows up here


@pytest.mark.parametrize(("league", "kind", "game_id"), CASES, ids=IDS)
def test_game_all_matches_baseballr_and_the_single_functions(offline_espn, league, kind, game_id):  # noqa: F811
    game = GAME_ALL[league](game_id)
    assert list(game) == ["Plays", "Team", "Player"]
    assert len(offline_espn) == 1  # one request for all three
    for part, frame in game.items():
        want = r_output(f"espn_{league}_game_all__{game_id}__{part}")
        if want is None:
            assert frame.height == 0
            continue
        assert_matches_r(frame, want, skip=R_WRONG if part == "Plays" else ())
    team_box, player_box = BOXES[league]
    assert game["Plays"].equals(PBP[league](game_id))
    assert game["Team"].equals(team_box(game_id))
    assert game["Player"].equals(player_box(game_id))


def test_away_first_header():
    """ESPN lists the home team first in every captured game; baseballr's other branch takes the home
    team's dark logo as its logo (R/espn_mlb_data.R:3001-3004) and the home record from the away
    team's list. Payload: tests/espn_baseball_parsed/make_derived.py."""
    with gzip.open(FIXTURES / "derived" / "mlb_summary_401569534_away_first.json.gz", "rt", encoding="utf-8") as fh:
        payload = json.load(fh)
    got = helper_espn_mlb_pbp(payload)
    want = r_output("helper_espn_mlb_pbp__mlb_summary_401569534_away_first")
    assert want is not None
    assert_matches_r(got, want, skip=("home_team_logo", "home_team_record"))
    comps = {c["homeAway"]: c for c in payload["header"]["competitions"][0]["competitors"]}
    home_logos = [lg["href"] for lg in comps["home"]["team"]["logos"]]
    assert got["home_team_logo"][0] == home_logos[0]
    assert got["home_team_logo_dark"][0] == home_logos[1]
    assert want["home_team_logo"][0] == home_logos[1]  # baseballr's dark logo
    assert got["home_team_record"][0] == _records(payload)["home"]
    # the result does not depend on the order ESPN lists the teams in
    assert got.equals(helper_espn_mlb_pbp(summary_payload("mlb", 401569534)))


def test_participants_are_positional_with_the_pitcher_first():
    payload = summary_payload("mlb", MLB_GAMES["regular"])
    pbp = helper_espn_mlb_pbp(payload)
    for play, row in zip(payload["plays"], pbp.iter_rows(named=True), strict=True):
        parts = play.get("participants") or []
        assert row["type"] == ([p["type"] for p in parts] or None)
        for slot in range(3):
            want = int(parts[slot]["athlete"]["id"]) if slot < len(parts) else None
            assert row[f"athlete_id_{slot + 1}"] == want
    with_batter = pbp.filter(pl.col("type").list.len() >= 2)
    assert (with_batter["type"].list.first() == "pitcher").all()


def test_extra_innings_and_dtypes():
    pbp = helper_espn_mlb_pbp(summary_payload("mlb", MLB_GAMES["extra"]))
    assert pbp["period_number"].max() == 12
    for col, dtype in PBP_SCHEMA.items():
        assert pbp.schema[col] == dtype, col
    for col in pbp.columns:
        if col == "id" or col.endswith("_id") or col.startswith("athlete_id_"):
            assert pbp.schema[col] == pl.Int64, col
    assert pbp["game_id"].unique().to_list() == [MLB_GAMES["extra"]]
    assert pbp["id"].n_unique() == pbp.height


def test_college_pbp_has_fewer_play_fields():
    college = helper_espn_mlb_pbp(summary_payload("college_baseball", COLLEGE_GAMES["postseason"]))
    assert college.height > 0
    assert "pitch_velocity" not in college.columns
    assert college["season_type"].unique().to_list() == [6]


@pytest.mark.parametrize("payload", [{}, {"plays": []}, None, {"plays": ["x"]}, {"plays": 1}])
def test_empty_payloads_keep_the_schema(payload):
    got = helper_espn_mlb_pbp(payload)
    assert got.height == 0 and dict(got.schema) == PBP_SCHEMA


def test_malformed_containers_read_as_missing():
    """A scalar where ESPN sends an object or array blanks that part and leaves the rest of the game."""
    payload = summary_payload("mlb", MLB_GAMES["regular"])
    want = helper_espn_mlb_pbp(payload)
    payload["plays"][0]["participants"] = [{"athlete": "bad"}]
    payload["plays"][1]["participants"] = 7
    for comp in payload["header"]["competitions"][0]["competitors"]:
        comp["team"], comp["record"] = "bad", 3
    got = helper_espn_mlb_pbp(payload)
    assert got.height == want.height
    assert got["athlete_id_1"][:2].to_list() == [None, None]
    assert got["athlete_id_1"][2:].equals(want["athlete_id_1"][2:])
    assert got["home_team_id"].null_count() == got["away_team_record"].null_count() == got.height
    assert got["home_team_score"].equals(want["home_team_score"])


def test_a_large_numeric_id_is_exact():
    """ESPN sends ids as text; as a number past 2**53 one would be rounded by a double."""
    payload = summary_payload("mlb", MLB_GAMES["regular"])
    for i, play in enumerate(payload["plays"]):
        play["id"] = 2**53 + 1 + i
    got = helper_espn_mlb_pbp(payload)
    assert got["id"].to_list() == got["play_id"].to_list() == [2**53 + 1 + i for i in range(got.height)]


def test_raw_returns_the_payload(offline_espn):  # noqa: F811
    raw = espn_mlb_pbp(MLB_GAMES["regular"], raw=True)
    assert isinstance(raw, dict) and "plays" in raw


def test_return_as_pandas(offline_espn):  # noqa: F811
    game = espn_mlb_game_all(MLB_GAMES["regular"], return_as_pandas=True)
    assert str(game["Plays"]["athlete_id_1"].dtype).startswith("int64")
    assert str(game["Player"]["athlete_id"].dtype).startswith("int64")
    assert list(game["Player"].columns) == list(PLAYER_BOX_SCHEMA)
