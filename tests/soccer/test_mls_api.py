"""Offline tests for the official MLS web API (``mls_api``) stem.

Asserts the five parsers against the real trimmed captures in
``tests/fixtures/mls_api/`` (never synthetic payloads), plus the three-host URL
construction of the generated wrappers and the empty/malformed contract.
No network.
"""

from __future__ import annotations

from types import SimpleNamespace

import json
from pathlib import Path
from typing import Any, Dict

import polars as pl
import pytest

from sportsdataverse.soccer.mls import mls_api
from sportsdataverse.soccer.mls.mls_api_parsers import (
    parse_mls_api,
    parse_mls_entity,
    parse_mls_match,
    parse_mls_match_commentary,
    parse_mls_match_events,
    parse_mls_standings,
)

FIXTURES = Path(__file__).parents[1] / "fixtures" / "mls_api"


def _load(stem: str) -> Any:
    return json.loads((FIXTURES / f"{stem}.json").read_text(encoding="utf-8"))


class _Recorder:
    def __init__(self, payload: Any = None) -> None:
        self.payload = payload if payload is not None else {}
        self.url: str = ""
        self.params: Dict[str, Any] = {}

    def __call__(self, url: str, params: Any = None, **kwargs: Any) -> Any:
        self.url = url
        self.params = params or {}
        return self.payload


@pytest.fixture()
def recorder(monkeypatch: pytest.MonkeyPatch) -> _Recorder:
    rec = _Recorder()
    monkeypatch.setattr(mls_api, "_get", rec)
    return rec


# ---------------------------------------------------------------------------
# parse_mls_api -- envelopes the SPEC says are bare arrays
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("stem", "expected"),
    [
        ("statsapi_competitions", {"competition_id", "competition_name", "competition_type"}),
        ("statsapi_competitions_seasons", {"season_id", "season"}),
        ("statsapi_matches_by_season", {"match_id", "home_team_id", "away_team_id", "season_id"}),
        ("sportapi_players_byclub", {"sportec_id", "club_sportec_id", "position"}),
        ("dapi_seasons_query", {"slug", "fields_sportec_id"}),
    ],
)
def test_parse_mls_api_unwraps_the_rows_key(stem: str, expected: set) -> None:
    """The spec declares bare arrays for several of these; the capture is truth."""
    df = parse_mls_api(_load(stem))
    assert df.height >= 1
    assert expected <= set(df.columns)


def test_parse_mls_api_ids_are_utf8() -> None:
    df = parse_mls_api(_load("statsapi_matches_by_season"))
    for col in ("match_id", "season_id", "competition_id", "home_team_id", "away_team_id", "stadium_id"):
        assert df.schema[col] == pl.String, col


def test_parse_mls_api_accepts_a_bare_array() -> None:
    df = parse_mls_api(_load("sportapi_players_byclub"))
    assert df.height == 3


@pytest.mark.parametrize("raw", [None, [], {}, "nope", 3])
def test_parse_mls_api_empty_or_malformed_is_zero_rows(raw: Any) -> None:
    df = parse_mls_api(raw)
    assert isinstance(df, pl.DataFrame)
    assert df.height == 0


# ---------------------------------------------------------------------------
# parse_mls_entity -- single record whose nested arrays are NOT rows
# ---------------------------------------------------------------------------


def test_parse_mls_entity_club_is_one_row() -> None:
    df = parse_mls_entity(_load("statsapi_club_single"))
    assert df.height == 1
    assert df.schema["club_id"] == pl.String
    assert "club_color_one_club_color" in df.columns  # nested object flattened


def test_parse_mls_entity_does_not_mistake_broadcasters_for_rows() -> None:
    """``/api/matches/{id}`` nests a ``broadcasters`` array that is not the table."""
    raw = _load("sportapi_match_single")
    assert len(raw["broadcasters"]) > 1
    df = parse_mls_entity(raw)
    assert df.height == 1
    assert df.schema["sportec_id"] == pl.String
    # the parallel Opta integer namespace never stringifies as "123.0"
    assert not df["opta_id"].cast(pl.String).str.ends_with(".0").any()


def test_parse_mls_entity_return_as_pandas() -> None:
    pdf = parse_mls_entity(_load("statsapi_club_single"), return_as_pandas=True)
    assert type(pdf).__module__.startswith("pandas")


@pytest.mark.parametrize("raw", [None, {}, "nope"])
def test_parse_mls_entity_empty_is_zero_rows(raw: Any) -> None:
    assert parse_mls_entity(raw).height == 0


# ---------------------------------------------------------------------------
# parse_mls_standings
# ---------------------------------------------------------------------------


def test_parse_mls_standings_splits_tables_and_entries() -> None:
    tables = parse_mls_standings(_load("statsapi_standings_conference"))
    assert set(tables) == {"tables", "entries"}
    assert tables["tables"].height == 2
    assert "entries" not in tables["tables"].columns
    entries = tables["entries"]
    assert entries.height == 6  # 2 conferences x 3 trimmed clubs
    assert {"competition_id", "season_id", "group", "position", "team_id", "points"} <= set(entries.columns)
    assert entries.schema["team_id"] == pl.String
    assert entries.schema["position"].is_integer()


def test_parse_mls_standings_entries_carry_the_parent_group() -> None:
    entries = parse_mls_standings(_load("statsapi_standings_conference"))["entries"]
    assert entries["group"].n_unique() == 2


@pytest.mark.parametrize("raw", [None, {}, {"tables": []}, "nope"])
def test_parse_mls_standings_empty_keeps_both_keys(raw: Any) -> None:
    tables = parse_mls_standings(raw)
    assert set(tables) == {"tables", "entries"}
    assert all(t.height == 0 for t in tables.values())


# ---------------------------------------------------------------------------
# parse_mls_match
# ---------------------------------------------------------------------------

_MATCH_KEYS = {"match_information", "environment", "teams", "players", "staff", "referees", "last_matches"}


def test_parse_mls_match_splits_every_block() -> None:
    tables = parse_mls_match(_load("statsapi_match_single"))
    assert set(tables) == _MATCH_KEYS
    assert tables["match_information"].height == 1
    assert tables["environment"].height == 1
    assert tables["teams"].height == 2
    assert set(tables["teams"]["side"]) == {"home", "away"}
    assert tables["players"].height == 6  # capture is trimmed to 3 per side
    assert {"side", "team_id", "person_id", "playing_position"} <= set(tables["players"].columns)
    assert tables["referees"].height >= 1
    assert "role" in tables["referees"].columns


@pytest.mark.parametrize("sides", [("home", "away"), ("home",), ("away",)])
def test_lineup_and_staff_keep_the_correct_team(sides: tuple[str, ...]) -> None:
    match = _load("match_report_match")
    tables = parse_mls_match({side: match[side] for side in sides})
    standings = parse_mls_standings(_load("statsapi_standings_conference"))["entries"]
    clubs = dict(standings.select("team_id", "team").rows())
    expected = [(side, match[side]["team_id"], clubs[match[side]["team_id"]]) for side in sides]
    for key in ("teams", "players", "staff"):
        actual = tables[key].select("side", "team_id", "team_name")
        assert actual.unique(maintain_order=True).rows() == expected


def test_parse_mls_match_person_ids_are_utf8() -> None:
    tables = parse_mls_match(_load("statsapi_match_single"))
    assert tables["players"].schema["person_id"] == pl.String
    assert tables["players"].schema["team_id"] == pl.String
    assert tables["referees"].schema["person_id"] == pl.String


def test_parse_mls_match_staff_is_grouped() -> None:
    tables = parse_mls_match(_load("statsapi_match_single"))
    assert tables["teams"]["official_staff"].to_list() == [None, None]
    staff = tables["staff"]
    assert "staff_group" in staff.columns
    assert set(staff["staff_group"]) <= {"trainer_staff", "official_staff"}


@pytest.mark.parametrize("raw", [None, {}, "nope", []])
def test_parse_mls_match_empty_keeps_every_key(raw: Any) -> None:
    """An unplayed match 404s, which reaches the parser as an empty body."""
    tables = parse_mls_match(raw)
    assert set(tables) == _MATCH_KEYS
    assert all(t.height == 0 for t in tables.values())


# ---------------------------------------------------------------------------
# parse_mls_match_events -- shots, events and the match (Inter Miami 3-2 Chicago Fire)
# ---------------------------------------------------------------------------


def test_parse_mls_match_events_goals_add_up_to_the_final_score() -> None:
    """Shots that scored plus the opponent's own goals are the score the feed states."""
    tables = parse_mls_match_events(_load("match_events"))
    info, shots, events = tables["match_info"], tables["shots"], tables["events"]
    assert (info.height, shots.height, events.height) == (1, 29, 84)
    own = events.filter(pl.col("event_type") == "own_goals")
    assert own.select("side", "player_name", "result").row(0) == ("home", "Rocco Ríos Novo", "0:1")
    goals = {side: shots.filter(pl.col("side") == side)["is_goal"].sum() for side in ("home", "away")}
    assert (goals["home"], goals["away"] + own.height) == (3, 2)
    assert info.select("home_team_goals", "away_team_goals").row(0) == (3, 2)


# (event_id, side of the box, side of the goal) in the words of MLS's own commentary on the same shots.
_MLS_WORDS = [
    ("1229800000234", "left", None),  # "from the left side of the box", away, first half
    ("1229800000480", "left", None),  # the same words, home, first half
    ("1229800000649", "right", "right"),  # "from the right half-space ... goes over to the right"
    ("1229800000334", None, "right"),  # "misses to the right"
    ("1229800000385", None, "left"),  # penalty "to the bottom left corner"
    ("1229800000769", None, "left"),  # "to the lower left zone", home, second half
    ("1229800000996", None, "right"),  # "to the middle right zone", away, second half
    ("1229800001033", "right", "left"),  # "from the right side of the box ... misses to the left"
    ("1229800001154", None, "left"),  # "goes over to the left"
    ("1229800001213", None, "right"),  # "to the lower right zone"
]


@pytest.mark.parametrize(("event_id", "box_side", "goal_side"), _MLS_WORDS)
def test_parse_mls_match_events_sides_agree_with_the_commentary(event_id: str, box_side: Any, goal_side: Any) -> None:
    shot = parse_mls_match_events(_load("match_events"))["shots"].row(
        by_predicate=pl.col("event_id") == event_id, named=True
    )
    if box_side:
        assert ("left" if shot["y"] > 34 else "right") == box_side
    if goal_side:
        assert ("right" if shot["goal_mouth_y"] > 0 else "left") == goal_side


def test_parse_mls_match_events_turns_every_shot_to_one_goal() -> None:
    """Both teams shoot at each end over the match; ``x`` / ``y`` put every shot at the far goal."""
    shots = parse_mls_match_events(_load("match_events"))["shots"]
    raw_ends = shots.group_by("side", "game_section").agg((pl.col("position_x") > 52.5).unique().alias("high"))
    assert raw_ends["high"].list.len().to_list() == [1, 1, 1, 1]
    assert raw_ends["high"].list.first().sum() == 2
    computed = ((105 - pl.col("x")) ** 2 + (34 - pl.col("y")) ** 2).sqrt()
    # The feed measures its distance apart from its position: 0.6 meters off at the median, 3.7 at most here.
    # The wrong goal would be 60 or more meters out.
    assert shots.select((computed - pl.col("distance_to_goal")).abs().max()).item() < 5
    in_box = (pl.col("x") >= 88.5) & pl.col("y").is_between(13.84, 54.16)
    assert shots.select((in_box == pl.col("inside_box")).all()).item()


def test_parse_mls_match_events_penalty_carries_its_nested_shot() -> None:
    shots = parse_mls_match_events(_load("match_events"))["shots"]
    penalty = shots.filter("is_penalty").row(0, named=True)
    assert (penalty["player_name"], penalty["xg"], penalty["is_goal"], penalty["is_shootout"]) == (
        "Luis Suárez",
        0.767,
        True,
        False,
    )
    assert (penalty["x"], penalty["y"], penalty["distance_to_goal"]) == (94.0, 34.0, 11.0)


def test_parse_mls_match_events_people_and_minutes() -> None:
    events = parse_mls_match_events(_load("match_events"))["events"]
    assert events["event_time"].is_sorted()
    assert events["minute"].null_count() == 0
    assert set(events["side"].drop_nulls()) == {"home", "away"}
    subs = events.filter(pl.col("event_type") == "substitutions")
    assert subs.select(pl.col("player_id", "other_player_id").null_count()).row(0) == (0, 0)
    fouls = events.filter(pl.col("event_type") == "fouls")
    assert fouls["team_id"].null_count() == 0
    late = events.filter(pl.col("stoppage_minute").is_not_null())
    assert set(late["minute"]) <= {45, 90}


@pytest.mark.parametrize("raw", [None, {}, "nope", [], {"events": [], "match_info": {}}, {"events": [{}, None]}])
def test_parse_mls_match_events_empty_keeps_every_key(raw: Any) -> None:
    tables = parse_mls_match_events(raw)
    assert set(tables) == {"match_info", "shots", "events"}
    assert all(t.height == 0 for t in tables.values())


def test_parse_mls_match_events_without_shots_or_positions() -> None:
    """A match with no location (the Canadian Championship) keeps the columns, null."""
    body = _load("match_events")
    for record in body["events"]:
        for key in ("position_x", "position_y", "distance_to_goal", "xG"):
            record["event"].pop(key, None)
            (record["event"].get("shot_at_goal") or {}).pop(key, None)
    shots = parse_mls_match_events(body)["shots"]
    assert shots.height == 29
    assert shots.select(pl.col("x", "y", "xg").null_count()).row(0) == (29, 29, 29)
    assert shots.schema["x"] == pl.Float64
    body["events"] = [r for r in body["events"] if r["type"] == "fouls"]
    tables = parse_mls_match_events(body)
    assert tables["shots"].height == 0 and tables["events"].height > 0


def test_match_events_asks_for_the_whole_match(recorder: _Recorder) -> None:
    recorder.payload = _load("match_events")
    tables = mls_api.mls_match_events(match_id="MLS-MAT-0009HM")
    assert recorder.url == "https://stats-api.mlssoccer.com/matches/MLS-MAT-0009HM/key_events"
    assert recorder.params["per_page"] == 1000
    assert tables["shots"].height == 29


# ---------------------------------------------------------------------------
# parse_mls_match_commentary -- the same match in MLS's own words
# ---------------------------------------------------------------------------


def test_parse_mls_match_commentary_reads_first_item_first() -> None:
    tables = parse_mls_match_commentary(_load("match_commentary"))
    info, text = tables["match_info"], tables["commentary"]
    assert (info.height, text.height) == (1, 87)
    assert info.select("match_title", "result").row(0) == ("Inter Miami CF:Chicago Fire FC", "3:2")
    assert text["event_time"].is_sorted()
    assert text["event_type"].to_list()[:2] == ["Lineups", "KickOff"]
    # the last whistle and the end of the match share a second, and the feed lists them either way round
    assert text["commentary"].to_list()[-1] == "End of match."
    assert text["commentary"].to_list()[-2] == "Second half ends, Inter Miami CF 3, Chicago Fire FC 2."
    goals = text.filter(pl.col("event_type") == "Goal")["commentary"].str.extract(r"oal! (\d:\d)\.")
    assert goals.to_list() == ["0:1", "1:1", "2:1", "2:2", "3:2"]


def test_parse_mls_match_commentary_joins_the_key_events() -> None:
    """Every key event has its sentence, at the same minute, for the same team and player."""
    text = parse_mls_match_commentary(_load("match_commentary"))["commentary"]
    events = parse_mls_match_events(_load("match_events"))["events"]
    both = events.join(text, on="event_id", suffix="_text")
    assert both.height == events.height == 84
    assert set(text["event_id"]) - set(events["event_id"]) == {"000000000001", "1229800001360", "999999999999"}
    for column in ("minute", "stoppage_minute", "game_section"):
        assert both.select(pl.col(column).eq_missing(pl.col(f"{column}_text")).all()).item(), column
    both = both.filter(pl.col("event_type") != "kick_off")  # its sentence names neither the team nor the player
    for column in ("team_id", "player_id"):
        assert both.select(pl.col(column).eq_missing(pl.col(f"{column}_text")).all()).item(), column
    named = both.filter(pl.col("player_name").is_not_null())
    assert named.height == 80
    assert named.select(pl.col("commentary").str.contains(pl.col("player_name"), literal=True).all()).item()


def test_parse_mls_match_commentary_clock_runs_through_stoppage_time() -> None:
    text = parse_mls_match_commentary(_load("match_commentary"))["commentary"]
    last = text.filter(pl.col("event_type") == "MatchEnd").row(0, named=True)
    assert (last["minute"], last["stoppage_minute"], last["clock_seconds"]) == (90, 9, 98 * 60 + 12)
    starts = text.filter(pl.col("event_type") == "KickOff")["clock_seconds"].to_list()
    assert starts == [0, 45 * 60]


@pytest.mark.parametrize("raw", [None, {}, [], {"commentary": []}, {"commentary": None, "match_info": None}])
def test_parse_mls_match_commentary_empty(raw: Any) -> None:
    tables = parse_mls_match_commentary(raw)
    assert set(tables) == {"match_info", "commentary"} and all(t.height == 0 for t in tables.values())


def test_mls_match_commentary_asks_for_the_whole_match(recorder: _Recorder) -> None:
    recorder.payload = _load("match_commentary")
    tables = mls_api.mls_match_commentary(match_id="MLS-MAT-0009HM", return_as_pandas=True)
    assert recorder.url == "https://stats-api.mlssoccer.com/matches/MLS-MAT-0009HM/commentary"
    assert recorder.params["per_page"] == 1000
    assert len(tables["commentary"]) == 87


# ---------------------------------------------------------------------------
# generated wrappers -- three hosts
# ---------------------------------------------------------------------------


def test_stats_api_host(recorder: _Recorder) -> None:
    mls_api.mls_competitions()
    assert recorder.url == "https://stats-api.mlssoccer.com/competitions"


def test_sportapi_host_override(recorder: _Recorder) -> None:
    mls_api.mls_sportapi_club_players(club_id="MLS-CLU-000001")
    assert recorder.url == "https://sportapi.mlssoccer.com/api/players/byClub/MLS-CLU-000001"


def test_dapi_host_override(recorder: _Recorder) -> None:
    mls_api.mls_content_season(slug="mls-regular-season-2026")
    assert recorder.url == "https://dapi.mlssoccer.com/v2/content/en-us/seasons/mls-regular-season-2026"


def test_standings_query_keys_are_the_wire_names(recorder: _Recorder) -> None:
    mls_api.mls_standings(
        competition_id="MLS-COM-000001",
        season_id="MLS-SEA-0001KA",
        category="conference",
        standings_type="home",
        is_live=True,
    )
    assert recorder.url == (
        "https://stats-api.mlssoccer.com/competitions/MLS-COM-000001/seasons/MLS-SEA-0001KA/standings"
    )
    assert recorder.params["category"] == "conference"
    assert recorder.params["type"] == "home"  # ``standings_type`` -> wire key ``type``
    assert recorder.params["is_live"] == "true"  # bool_str, not Python's "True"


def test_season_matches_bracketed_date_window(recorder: _Recorder) -> None:
    mls_api.mls_season_matches(
        season_id="MLS-SEA-0001KA",
        match_date_gte="2026-03-01",
        match_date_lte="2026-12-01",
        per_page=100,
    )
    assert recorder.params["match_date[gte]"] == "2026-03-01"
    assert recorder.params["match_date[lte]"] == "2026-12-01"
    assert recorder.params["per_page"] == 100


def test_wrapper_returns_raw_when_not_parsed(recorder: _Recorder) -> None:
    recorder.payload = _load("statsapi_competitions")
    assert mls_api.mls_competitions(return_parsed=False) == recorder.payload


def test_wrapper_count() -> None:
    assert len(mls_api.__all__) == 14


# ---------------------------------------------------------------------------
# runtime getter -- the site Referer the three hosts expect
# ---------------------------------------------------------------------------


def test_runtime_sends_the_site_referer(monkeypatch: pytest.MonkeyPatch) -> None:
    from sportsdataverse.soccer.mls import mls_api_runtime

    seen: Dict[str, Any] = {}

    class _Resp:
        def json(self) -> Any:
            return {"competitions": []}

    def _fake_download(url: str, params: Any = None, headers: Any = None, **kwargs: Any) -> Any:
        seen.update(url=url, params=params, headers=headers)
        return _Resp()

    monkeypatch.setattr(mls_api_runtime, "download", _fake_download)
    body = mls_api_runtime._get("https://stats-api.mlssoccer.com/competitions", params={"a": None, "b": 1})
    assert body == {"competitions": []}
    assert seen["headers"]["Referer"] == "https://www.mlssoccer.com/"
    assert "Mozilla" in seen["headers"]["User-Agent"]
    assert seen["params"] == {"b": 1}  # None-valued params stripped


def test_runtime_caller_headers_win(monkeypatch: pytest.MonkeyPatch) -> None:
    from sportsdataverse.soccer.mls import mls_api_runtime

    seen: Dict[str, Any] = {}
    monkeypatch.setattr(
        mls_api_runtime,
        "download",
        lambda url, params=None, headers=None, **kw: (
            seen.update(headers=headers) or SimpleNamespace(json=lambda: {"competitions": []})
        ),
    )
    assert mls_api_runtime._get("https://stats-api.mlssoccer.com/competitions", headers={"Referer": "x"}) == {
        "competitions": []
    }
    assert seen["headers"]["Referer"] == "x"
