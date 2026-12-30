"""Offline tests for the league feed families (NASCAR, MotoGP, UFC, World Rugby, NCAA.com, ...).

Every family is one ``LeagueFeed`` getter and one column table per frame (``sportsdataverse/_league_feeds.py``), so
the contract is tested once over all of them, on a trimmed real capture per endpoint, and then each family's own
arithmetic and joins.
"""

from __future__ import annotations

import datetime as dt
import importlib
import io
import json
import zipfile
from pathlib import Path
from typing import Any

import pandas as pd
import polars as pl
import pytest
import requests
import yaml

from sportsdataverse import _league_feeds as lf
from sportsdataverse.australian_football.squiggle_parsers import parse_squiggle_games
from sportsdataverse.errors import AssetFetchError, NoDataError, SchemaDriftWarning

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures"
FAMILIES = (
    "nascar",
    "indycar",
    "motogp",
    "ufc",
    "boxerbook",
    "open_boxing",
    "world_rugby",
    "nrl",
    "champion_data",
    "afl",
    "squiggle",
    "fivb",
    "ncaa_gql",
    "lpga",
    "dpworld",
    "wta",
    "unrivaled",
    "wpbl",
    "nfl_ngs_trends",
    "nll",
    "wagr",
    "let",
    "cricsheet",
    "openf1",
    "sumo",
    "ufa",
    "mfl",
    "fleaflicker",
    "lovb",
    "mlv",
    "ausl",
    "world_aquatics",
)
_DOCS = {
    stem: yaml.safe_load((ROOT / "tools" / "codegen" / "endpoints" / f"{stem}.yaml").read_text(encoding="utf-8"))
    for stem in FAMILIES
}
CASES = [(stem, ep["short"], ep["parser"]) for stem, doc in _DOCS.items() for ep in doc["endpoints"]]
IDS = [f"{stem}-{short}" for stem, short, _ in CASES]


def _load(stem: str, short: str) -> dict[str, Any]:
    return json.loads((FIXTURES / stem / f"{short}.json").read_text(encoding="utf-8"))


def _parser(stem: str, name: str) -> Any:
    return getattr(importlib.import_module(f"sportsdataverse.{_DOCS[stem]['parser_module']}"), name)


def _runtime(stem: str) -> Any:
    return importlib.import_module(_DOCS[stem]["getter_module"])


def _frame(stem: str, short: str) -> pl.DataFrame:
    name = next(ep["parser"] for ep in _DOCS[stem]["endpoints"] if ep["short"] == short)
    return _parser(stem, name)(_load(stem, short))


# -- every endpoint -------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("stem, short, parser", CASES, ids=IDS)
def test_capture_parses_to_rows_in_both_engines(stem, short, parser):
    """Rows, ids as Int64 or String, and the same columns in pandas. A drifted value warns, and warnings are errors."""
    raw = _load(stem, short)
    df = _parser(stem, parser)(raw)
    assert df.height > 0
    ids = [c for c in df.columns if c.endswith("_id") and df.schema[c] not in (pl.Int64, pl.String)]
    assert not ids, "an id is Int64, or String where the league's ids are text"
    pdf = _parser(stem, parser)(raw, return_as_pandas=True)
    assert isinstance(pdf, pd.DataFrame) and list(pdf.columns) == df.columns and len(pdf) == df.height


@pytest.mark.parametrize("payload", [None, {}, [], "x", {"items": "x"}, {"items": [1, "a"]}, {"_request": {}}])
@pytest.mark.parametrize("stem, short, parser", CASES, ids=IDS)
def test_empty_or_malformed_is_zero_rows_with_the_same_schema(stem, short, parser, payload):
    df = _parser(stem, parser)(payload)
    assert df.height == 0
    assert df.schema == _parser(stem, parser)(_load(stem, short)).schema


# -- the shared helpers ---------------------------------------------------------------------------------------------


def test_table_casts_each_dtype():
    columns = {
        "id": ("a.id", lf.INT),
        "name": lf.STR,
        "pct": lf.FLOAT,
        "won": lf.BOOL,
        "day": lf.DATE,
        "local": lf.LOCAL,
        "at": lf.UTC,
        "epoch": lf.UTC,
        "tags": lf.STRS,
        "ids": lf.INTS,
        "twice": (lambda row: row["a"]["id"] * 2, lf.INT),
    }
    row = {
        "a": {"id": 7.0},
        "name": " Ann ",
        "pct": "1,204.5%",
        "won": "1",
        "day": "2026-03-01T00:00:00",
        "local": "2026-03-01T19:30:00.1234567",
        "at": "2026-03-01T19:30:00+0100",
        "epoch": -1000,
        "tags": ["a", None],
        "ids": ["1", 2],
    }
    got = lf.table([row, 5, None], columns)
    assert got.schema == pl.Schema(lf.schema_of(columns))
    assert got.row(0, named=True) == {
        "id": 7,
        "name": "Ann",
        "pct": 1204.5,
        "won": True,
        "day": dt.date(2026, 3, 1),
        "local": dt.datetime(2026, 3, 1, 19, 30, 0, 123000),
        "at": dt.datetime(2026, 3, 1, 18, 30, tzinfo=dt.timezone.utc),
        "epoch": dt.datetime(1969, 12, 31, 23, 59, 59, tzinfo=dt.timezone.utc),
        "tags": ["a"],
        "ids": [1, 2],
        "twice": 14,
    }


@pytest.mark.parametrize("missing", ["", " ", "-", "N/A", "TBD", None])
def test_a_missing_value_is_null_without_a_warning(missing):
    df = lf.table([{"n": missing, "d": missing}], {"n": lf.INT, "d": lf.DATE})
    assert df.row(0) == (None, None)


@pytest.mark.parametrize(
    "dtype, value",
    [(lf.INT, "x"), (lf.INT, 1.5), (lf.FLOAT, {}), (lf.BOOL, "maybe"), (lf.DATE, "soon"), (lf.STR, {}), (lf.INTS, 3)],
)
def test_a_value_of_another_type_is_null_and_warns(dtype, value):
    with pytest.warns(SchemaDriftWarning, match=r"col .*: 1 of 2 values"):
        df = lf.table([{"col": value}, {}], {"col": dtype})
    assert df["col"].null_count() == 2


def test_dotnet_empty_date_is_null():
    assert lf.table([{"d": "0001-01-01T00:00:00"}], {"d": lf.UTC})["d"][0] is None


def test_us_date_and_without():
    columns = {"d": (lf.us_date("d"), lf.DATE), "n": (lf.without("n", "0"), lf.INT)}
    df = lf.table([{"d": "3/7/2026", "n": "0"}, {"d": None, "n": "4"}], columns)
    assert df.rows() == [(dt.date(2026, 3, 7), None), (None, 4)]


class _Answers:
    """Stands in for ``_codegen_runtime._get``: replays bodies, keeps what was asked."""

    def __init__(self, *bodies: Any) -> None:
        self.bodies, self.calls = list(bodies), []

    def __call__(self, url: str, params: Any = None, **kwargs: Any) -> Any:
        self.calls.append((url, params, kwargs))
        return self.bodies.pop(0)


def _answer(monkeypatch: pytest.MonkeyPatch, *bodies: Any) -> _Answers:
    fake = _Answers(*bodies)
    monkeypatch.setattr(lf._rt, "_get", fake)
    return fake


def test_get_stamps_the_request_and_wraps_a_list(monkeypatch):
    fake = _answer(monkeypatch, [{"id": 1}], {"id": 2})
    feed = lf.LeagueFeed([r"/v1/(?P<season>\d+)/(?P<name>[^/]+)"], headers={"X-A": "a"}, min_interval=0)
    first = feed.get("https://h/v1/2026/a%20b", {"q": True, "n": 5.0, "none": None}, headers={"X-B": "b"})
    assert first == {"items": [{"id": 1}], "_request": {"season": "2026", "name": "a b", "q": "true", "n": "5"}}
    assert fake.calls[0][1] == {"q": "true", "n": "5"}
    assert fake.calls[0][2]["headers"] == {"Accept": "application/json", "X-A": "a", "X-B": "b"}
    assert 403 not in fake.calls[0][2]["retry_statuses"], "a refusal is not asked again"
    assert feed.get("https://h/other", stamp={"k": "v"}) == {"id": 2, "_request": {"k": "v"}}


def test_get_leaves_a_pause_between_requests(monkeypatch):
    _answer(monkeypatch, {}, {}, {})
    clock, slept = [100.0], []
    monkeypatch.setattr(lf.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(lf.time, "sleep", slept.append)
    feed = lf.LeagueFeed(min_interval=0.5)
    feed.get("https://h/a")
    assert slept == []
    clock[0] += 0.2
    feed.get("https://h/b")
    assert slept == [pytest.approx(0.3)]
    clock[0] += 5
    feed.get("https://h/c")
    assert len(slept) == 1


def test_pages_joins_every_page_once(monkeypatch):
    fake = _answer(monkeypatch, *({"rows": [n], "info": {"pages": 3}} for n in range(3)))
    feed = lf.LeagueFeed(min_interval=0)
    assert feed.pages("https://h/a", {"size": 1}, "info.pages")["rows"] == [0, 1, 2]
    assert [call[1].get("page") for call in fake.calls] == [None, "1", "2"]


def test_pages_fetches_only_the_page_asked_for(monkeypatch):
    fake = _answer(monkeypatch, {"rows": [1], "info": {"pages": 3}})
    assert lf.LeagueFeed(min_interval=0).pages("https://h/a", {"page": 1}, "info.pages")["rows"] == [1]
    assert len(fake.calls) == 1


def test_pages_refuses_to_cut_a_long_answer_short(monkeypatch):
    _answer(monkeypatch, {"rows": [1], "info": {"pages": 41}})
    with pytest.raises(ValueError, match="41 pages"):
        lf.LeagueFeed(min_interval=0).pages("https://h/a", None, "info.pages")


# -- the request stamp ----------------------------------------------------------------------------------------------

_NASCAR = "https://cf.nascar.com"


@pytest.mark.parametrize(
    "stem, url, want",
    [
        ("nascar", f"{_NASCAR}/cacher/2026/race_list_basic.json", {"season": "2026"}),
        ("nascar", f"{_NASCAR}/cacher/2026/1/5596/weekend-feed.json", ("2026", "1", "5596")),
        ("nascar", f"{_NASCAR}/loopstats/prod/2026/1/5596.json", ("2026", "1", "5596")),
        ("nascar", f"{_NASCAR}/cacher/live/series_1/5596/live-feed.json", {"series_id": "1", "race_id": "5596"}),
        ("motogp", "https://h/motogp/v1/results/session/ab-1/classification", {"session_id": "ab-1"}),
        ("ufc", "https://h/api/v3/event/live/1300.json", {"event_id": "1300"}),
        ("ufc", "https://h/api/v3/fight/live/12617.json", {"fight_id": "12617"}),
        ("boxerbook", "https://boxerbook.com/v1/rankings/w_p4p", {"division": "w_p4p"}),
        ("world_rugby", "https://h/rugby/v3/rankings/wru", {"sport": "wru"}),
        ("world_rugby", "https://h/rugby/v3/match/m-1/timeline", {"match_id": "m-1"}),
        ("world_rugby", "https://h/rugby/v3/event/e-1/squad/52", {"event_id": "e-1", "team_id": "52"}),
        ("nrl", "https://h/draw/nrl-premiership/2026/round-1/a-v-b/data", "nrl-premiership/2026/round-1/a-v-b"),
        ("champion_data", "https://h/data/12949/fixture.json", {"competition_id": "12949"}),
        ("champion_data", "https://h/data/1/2.json", {"competition_id": "1", "match_id": "2"}),
        ("afl", "https://h/afl/v2/compseasons/85/ladders", {"comp_season_id": "85"}),
    ],
)
def test_path_arguments_are_stamped(stem, url, want):
    if isinstance(want, tuple):
        want = dict(zip(("season", "series_id", "race_id"), want))
    elif isinstance(want, str):
        want = {"match_path": want}
    assert _runtime(stem).FEED.path_args(url) == want


# -- family by family -----------------------------------------------------------------------------------------------


def test_nascar_frames_share_the_race_key():
    keys = ["season", "series_id", "race_id"]
    for short in ("race_results", "stage_results", "cautions", "weekend_runs", "lap_times", "lap_notes", "loop_stats"):
        assert _frame("nascar", short).select(keys).unique().rows() == [(2026, 1, 5596)], short
    live = _frame("nascar", "live_feed")
    assert "season" not in live.columns and live["race_id"].unique().to_list() == [5596]
    assert (live["passing_differential"] == live["passes_made"] - live["times_passed"]).all()


def test_nascar_stage_points_follow_the_finish():
    stage = _frame("nascar", "stage_results").filter(pl.col("stage_number") == 1).sort("finishing_position")
    assert stage["stage_points"].to_list() == [11 - p for p in stage["finishing_position"]]


def test_indycar_points_split_by_track_type_and_race():
    standings = _frame("indycar", "standings")
    assert (standings["points"] == standings["oval_points"] + standings["road_points"]).all()
    races = _frame("indycar", "race_points").group_by("driver_name").agg(pl.col("points").sum().alias("by_race"))
    both = standings.join(races, on="driver_name")
    assert both.height > 0 and (both["points"] == both["by_race"]).all()


def test_motogp_session_belongs_to_its_event():
    sessions, grid, results = (_frame("motogp", s) for s in ("sessions", "grid", "session_results"))
    assert sessions["event_id"].unique().to_list() == grid["event_id"].unique().to_list()
    assert set(results["session_id"]) <= set(sessions["session_id"])
    assert set(grid["rider_id"]) & set(results["rider_id"])


def test_ufc_outcomes_statistics_and_cards_agree():
    event, fighters = _frame("ufc", "event"), _frame("ufc", "fighters")
    assert fighters.height == 2 * event.height
    red = event.join(fighters, left_on=["fight_id", "red_fighter_id"], right_on=["fight_id", "fighter_id"])
    assert red.height == event.height and (red["red_outcome"] == red["outcome"]).all()
    stats = _frame("ufc", "fight_stats")
    for what in ("attempted", "landed"):
        parts = sum(stats[f"total_{where}_strikes_{what}"] for where in ("head", "body", "leg"))
        assert (stats[f"total_strikes_{what}"] == parts).all()
    assert set(_frame("ufc", "scorecards")["event_id"]) == {1300}


def test_ufc_round_null_is_the_whole_fight():
    stats = _frame("ufc", "fight_stats")
    whole = stats.filter(pl.col("round").is_null()).sort("fighter_id")
    rounds = stats.filter(pl.col("round").is_not_null()).group_by("fighter_id").agg(pl.col("sig_strikes_landed").sum())
    assert whole["sig_strikes_landed"].to_list() == rounds.sort("fighter_id")["sig_strikes_landed"].to_list()


def test_world_rugby_timeline_adds_up_to_the_score():
    match = _frame("world_rugby", "matches").row(0, named=True)
    timeline = _frame("world_rugby", "match_timeline")
    assert timeline["match_id"].unique().to_list() == [match["match_id"]]
    assert set(timeline["team_id"].drop_nulls()) <= {match["home_team_id"], match["away_team_id"]}
    table = _frame("world_rugby", "event_standings")
    assert (table["played"] == table["won"] + table["drawn"] + table["lost"]).all()
    assert (table["points"] == 4 * table["won"] + 2 * table["drawn"] + table["bonus_points"]).all()


def test_world_rugby_unknown_home_team_does_not_move_the_away_team():
    raw = _load("world_rugby", "matches")
    match = raw["content"][0]
    away = match["teams"][1]["name"]
    match["teams"][0] = None
    row = _parser("world_rugby", "parse_world_rugby_matches")(raw).row(0, named=True)
    assert row["home_team_name"] is None and row["away_team_name"] == away


def _nrl_timeline(*events: dict) -> pl.DataFrame:
    return _parser("nrl", "parse_nrl_match_timeline")({"matchId": 20171111230, "timeline": list(events)})


def test_nrl_field_goal_listed_twice_is_one_row():
    # sharks-v-bulldogs, 2017 round 12: the page lists the winning field goal of a 9-8 match twice
    missed = {"title": "1 Point Field Goal-Missed", "type": "OnePointFieldGoalMissed", "gameSeconds": 4428}
    made = {"title": "1 Point Field Goal-Made", "type": "OnePointFieldGoal", "gameSeconds": 4660}
    who = {"playerId": 501183, "teamId": 500028}
    made = {**made, **who, "homeScore": 9, "awayScore": 8}
    later = {**made, "gameSeconds": 4700, "homeScore": 10}
    error = {"title": "Error", "type": "Error", "gameSeconds": 4710, **who}
    out = _nrl_timeline({**missed, **who}, made, {**made, "content": {"contentId": 1}}, later, error, error)
    # a second field goal stays, and so does a repeated error: the league's error counts include it
    assert out["game_seconds"].to_list() == [4428, 4660, 4700, 4710, 4710]
    assert out["event_number"].to_list() == [1, 2, 3, 4, 5]


def test_nrl_malformed_field_goal_is_a_warning_not_a_crash():
    goal = {"title": "1 Point Field Goal-Made", "type": "OnePointFieldGoal", "gameSeconds": 5, "playerId": [1]}
    with pytest.warns(SchemaDriftWarning, match=r"player_id.*home_score"):
        out = _nrl_timeline(goal, {**goal, "homeScore": {}})
    assert out["player_id"].to_list() == [None, None]
    with pytest.warns(SchemaDriftWarning, match="game_seconds"):
        out = _nrl_timeline({**goal, "playerId": 1, "gameSeconds": []})
    assert out["game_seconds"].to_list() == [None]


def test_nrl_before_2013_has_no_event_times_and_no_repeated_field_goal():
    # roosters-v-raiders, 2000 round 12: every event between kick-off and full time is at second 0
    kick_off = {"title": "KICK OFF", "type": "GameTime", "gameSeconds": 0, "teamId": 0}
    goal = {"title": "1 Point Field Goal-Made", "type": "OnePointFieldGoal", "gameSeconds": 0, "playerId": 855}
    goal = {**goal, "teamId": 500001, "homeScore": 15, "awayScore": 12}
    full_time = {"title": "FULL TIME", "type": "GameTime", "gameSeconds": 4800, "teamId": 0}
    out = _nrl_timeline(kick_off, goal, goal, {**goal, "playerId": 856}, full_time)
    assert out["game_seconds"].to_list() == [0, None, None, 4800]
    assert out["player_id"].to_list() == [None, 855, 856, None]


def test_nrl_match_path_opens_the_match():
    schedule = _frame("nrl", "schedule")
    assert _load("nrl", "match_lineups")["_request"]["match_path"] in set(schedule["match_path"])
    ladder = _frame("nrl", "ladder")
    assert (ladder["point_differential"] == ladder["points_for"] - ladder["points_against"]).all()
    lineup, box = _frame("nrl", "match_lineups"), _frame("nrl", "match_player_stats")
    assert box.join(lineup, on=["match_id", "team_id", "player_id"]).height == box.height


def test_champion_data_box_and_flow_belong_to_the_fixture():
    fixture = _frame("champion_data", "fixture").filter(pl.col("match_id") == 129490101).row(0, named=True)
    squads = {fixture["home_squad_id"], fixture["away_squad_id"]}
    for short in ("player_stats", "score_flow"):
        df = _frame("champion_data", short)
        assert set(df["squad_id"]) <= squads and df["match_id"].unique().to_list() == [129490101]


@pytest.mark.parametrize("stem, short", [("afl", "matches"), ("squiggle", "games")])
def test_australian_football_scores_are_six_a_goal(stem, short):
    df = _frame(stem, short)
    for side in ("home", "away"):
        assert (df[f"{side}_score"] == 6 * df[f"{side}_goals"] + df[f"{side}_behinds"]).all()


def test_squiggle_is_final_keeps_the_finals_code():
    """``is_final`` says which kind of final a game was, so it is an integer: a Boolean would lose the kind."""
    assert _frame("squiggle", "games")["is_final"].to_list() == [0] * 9
    df = parse_squiggle_games(_load("squiggle", "games_finals"))
    assert df.schema["is_final"] == pl.Int64
    assert df.select("round_name", "is_final", "is_grand_final").unique(maintain_order=True).rows() == [
        ("Round 8", 0, False),
        ("Wildcard Finals", 7, False),
        ("Finals Week 1", 3, False),
        ("Finals Week 1", 2, False),
        ("Semi-Finals", 4, False),
        ("Preliminary Finals", 5, False),
        ("Grand Final", 6, True),
    ]
    # The losers of a 3 (qualifying final) play on in the semi-finals; the losers of a 2 (elimination final) are out.
    loser = pl.when(pl.col("winner") == pl.col("home_team")).then("away_team").otherwise("home_team")
    lost = {code: set(df.filter(pl.col("is_final") == code).select(loser).to_series()) for code in (2, 3)}
    semis = df.filter(pl.col("is_final") == 4)
    semi_teams = {*semis["home_team"], *semis["away_team"]}
    assert len(lost[3]) == len(lost[2]) == 2
    assert lost[3] <= semi_teams and not lost[2] & semi_teams


def test_squiggle_draw_has_no_winner():
    df = parse_squiggle_games(_load("squiggle", "games_finals"))
    drawn = df.filter(pl.col("home_score") == pl.col("away_score"))
    assert drawn.select("winner", "winner_team_id", "percent_complete").rows() == [(None, None, 100)]
    assert df["winner"].null_count() == 1


def test_afl_and_squiggle_agree_on_the_round():
    ours, theirs = _frame("afl", "matches"), _frame("squiggle", "games")
    both = ours.join(theirs, on="start_time", suffix="_squiggle")
    assert both.height == ours.height == theirs.height
    assert (both["home_score"] == both["home_score_squiggle"]).all()
    assert (both["away_score"] == both["away_score_squiggle"]).all()


@pytest.mark.parametrize("short, sets", [("volleyball_matches", 5), ("beach_matches", 3)])
def test_fivb_sets_won_follow_the_set_scores(short, sets):
    df = _frame("fivb", short)
    for mine, other in (("a", "b"), ("b", "a")):
        won = sum(
            (df[f"team_{mine}_set_{n}"] > df[f"team_{other}_set_{n}"]).fill_null(False).cast(pl.Int64)
            for n in range(1, sets + 1)
        )
        assert (df[f"team_{mine}_sets"] == won).all()


def test_ncaa_box_belongs_to_the_game():
    game = _frame("ncaa_gql", "game").row(0, named=True)
    teams = {game["home_team_id"]: "home", game["away_team_id"]: "away"}
    for short in ("boxscore", "team_stats"):
        rows = _frame("ncaa_gql", short).select("contest_id", "team_id", "home_away").unique()
        assert {r[1]: r[2] for r in rows.rows()} == teams and set(rows["contest_id"]) == {game["contest_id"]}
    assert game["contest_id"] in set(_frame("ncaa_gql", "scoreboard")["contest_id"])


# -- the getters that build their own request -----------------------------------------------------------------------


def test_squiggle_separates_its_query_with_semicolons(monkeypatch):
    fake = _answer(monkeypatch, {"games": []})
    raw = _runtime("squiggle")._get("https://api.squiggle.com.au/", {"q": "games", "year": 2026, "round": None})
    assert fake.calls[0][0] == "https://api.squiggle.com.au/?q=games;year=2026"
    assert raw["_request"] == {"q": "games", "year": "2026"}


def test_fivb_request_is_escaped_xml_and_needs_a_filter():
    build = _runtime("fivb").request_xml
    xml = build({"operation": "GetBeachMatchList", "NoTournament": 8938, "Name": '<"&'})["Request"]
    assert 'Type="GetBeachMatchList"' in xml and 'NoTournament="8938"' in xml and "PointsTeamBSet3" in xml
    assert "Set4" not in xml and "Name='&lt;\"&amp;'" in xml
    with pytest.raises(ValueError, match="name a tournament"):
        build({"operation": "GetBeachMatchList", "NoTournament": None})


def test_fivb_error_inside_a_200_is_a_failed_fetch(monkeypatch):
    _answer(monkeypatch, {"responses": [{"errors": [{"code": "BadParameter", "detail": "Unknown request"}]}]})
    with pytest.raises(AssetFetchError, match="BadParameter Unknown request"):
        _runtime("fivb")._get("https://www.fivb.org/vis2009/XmlRequest.asmx", data={"Request": "<Requests/>"})


def test_ncaa_query_is_compact_json_with_numbers_as_numbers():
    wire = _runtime("ncaa_gql")._build_query(
        {"operation": "scoreboard", "sport_code": "WVB", "division": 1, "season": 2026.0, "contest_date": "12/17/2026"}
    )
    assert " " not in wire["variables"] + wire["extensions"]
    assert json.loads(wire["variables"]) == {
        "sportCode": "WVB",
        "division": 1,
        "seasonYear": 2026,
        "contestDate": "12/17/2026",
    }


def test_ncaa_box_query_is_picked_by_sport():
    rt = _runtime("ncaa_gql")
    hashes = {code: rt._hash("boxscore", code) for code in rt._SPORT}
    assert hashes["MBB"] == hashes["WBB"] != hashes["MFB"]
    assert rt._hash("pbp", "WVB") == rt._hash("pbp", None) != rt._hash("pbp", "MFB")
    with pytest.raises(ValueError, match="no box score query for sport_code='XXX'"):
        rt._hash("team_stats", "XXX")


@pytest.mark.parametrize("message, hint", [("PersistedQueryNotFound", "out of date"), ("boom", "boom$")])
def test_ncaa_graphql_error_is_a_failed_fetch(monkeypatch, message, hint):
    _answer(monkeypatch, {"errors": [{"message": message}]})
    with pytest.raises(AssetFetchError, match=hint):
        _runtime("ncaa_gql")._get("https://sdataprod.ncaa.com/", {"operation": "game", "contest_id": 1})


# -- the tours' own sites ------------------------------------------------------------------------------------------


def test_lpga_scorecard_adds_up_to_its_rounds():
    rounds = _frame("lpga", "round_stats").sort("round")
    holes = _frame("lpga", "scorecard").group_by("round").agg(pl.len(), pl.col("score", "par").sum()).sort("round")
    assert holes["len"].to_list() == [18] * rounds.height
    assert holes["score"].to_list() == rounds["score"].to_list()
    assert (rounds["front_nine"] + rounds["back_nine"]).to_list() == rounds["score"].to_list()
    running = (holes["score"] - holes["par"]).cum_sum().to_list()
    assert running == rounds["tournament_to_par"].to_list()


@pytest.mark.parametrize("short", ["results", "player_results"])
def test_lpga_round_scores_add_up_to_the_total(short):
    for row in _frame("lpga", short).drop_nulls("total").iter_rows(named=True):
        assert sum(int(s) for s in row["round_scores"]) == row["total"], row


def test_lpga_getter_picks_the_host_by_tour(monkeypatch):
    fake = _answer(monkeypatch, {"result": []})
    rt, url = _runtime("lpga"), "https://www.lpga.com/-/statistics/statstable"
    raw = rt._get(url, {"tour": "Epson", "season": 2026})
    assert fake.calls[0][0].startswith("https://www.epsontour.com/-/statistics/statstable")
    assert raw["_request"]["tour"] == "epson" and "tour" not in str(fake.calls[0][1:])
    for bad in ({"tour": "let"}, {"section": "nope"}):
        with pytest.raises(ValueError, match="must be one of"):
            rt._get(url, bad)
    assert len(fake.calls) == 1


def test_wta_set_statistics_add_up_to_the_match():
    stats = _frame("wta", "match_stats")
    counts = ["aces", "double_faults", "service_points_won", "service_points_played", "total_points_won"]
    for side in ("a", "b"):
        rows = stats.filter(pl.col("side") == side)
        match, sets = rows.filter(pl.col("set_number") == 0), rows.filter(pl.col("set_number") > 0)
        assert sets.select(pl.col(counts).sum()).rows() == match.select(counts).rows(), side


def test_wta_joint_event_draw_keeps_the_atp_ids_apart():
    draw = _parser("wta", "parse_wta_tournament_draw")(_load("wta", "tournament_draw_joint_event"))
    men, women = draw.filter(pl.col("event") == "MD"), draw.filter(pl.col("event") == "LD")
    assert men.height == women.height == 2
    for who in ("player", "partner"):
        assert men[f"{who}_id"].null_count() == women[f"{who}_code"].null_count() == 2
        assert men[f"{who}_code"].null_count() == women[f"{who}_id"].null_count() == 0
    assert draw.filter(pl.col("player") == "Novak Djokovic")["player_code"].to_list() == ["D643"]


@pytest.mark.parametrize("short", ["tournament_matches", "match_score"])
def test_wta_winner_won_more_sets(short):
    done = _frame("wta", short).filter(pl.col("outcome") == "completed")
    assert done.height
    for row in done.iter_rows(named=True):
        sets = [(row[f"set{n}_a"], row[f"set{n}_b"]) for n in (1, 2, 3)]
        won = sum(a > b for a, b in sets if a is not None and b is not None)
        lost = sum(a < b for a, b in sets if a is not None and b is not None)
        assert row["winner"] == ("a" if won > lost else "b"), row


def test_wta_discipline_is_spelled_the_way_each_route_wants():
    query = _runtime("wta")._route_query
    ranked, matches = (
        "https://api.wtatennis.com/tennis/players/ranked",
        "https://api.wtatennis.com/tennis/players/1/matches",
    )
    assert query(ranked, {"discipline": "Doubles"}) == {
        "type": "rankDoubles",
        "metric": "DOUBLES",
        "pageSize": 100,
    }
    assert query(matches, {"discipline": "singles", "year": None}) == {"type": "S", "pageSize": 100}
    with pytest.raises(ValueError, match="'singles' or 'doubles'"):
        query(matches, {"discipline": "mixed"})


def test_wta_reads_every_page_and_only_the_page_asked_for(monkeypatch):
    rt, url = _runtime("wta"), "https://api.wtatennis.com/tennis/players/ranked"
    pages = [{"items": [{"page": p}] * n} for p, n in enumerate((100, 100, 7))]
    asked: list = []

    def get(_url, params=None, **_):
        asked.append(params.get("page", 0))
        return json.loads(json.dumps(pages[params.get("page", 0)]))

    monkeypatch.setattr(rt.FEED, "get", get)
    assert len(rt._get(url, {})["items"]) == 207 and asked == [0, 1, 2]
    assert len(rt._get(url, {"page": 2})["items"]) == 7 and asked == [0, 1, 2, 2]
    pages[:] = [{"items": [{}] * 100}] * (rt.MAX_PAGES + 1)
    with pytest.raises(ValueError, match="over 60 pages"):
        rt._get(url, {})


def test_dpworld_schedule_identifies_completed_events_and_their_winners():
    # The tour's 2027 season starts in calendar 2026. Never infer it from the date.
    results = _frame("dpworld", "schedule").filter(pl.col("completed"))
    assert results.select("season", "event_id", "winner_id").rows() == [
        (2027, 2027100, 41420),
        (2027, 2027101, 41763),
    ]
    winners = _frame("dpworld", "recent_winners")
    assert winners.select("order", "player_id").rows() == [
        (p["SortOrder"], p["PlayerId"]) for p in _load("dpworld", "recent_winners")["initialRecentWinnersData"]["data"]
    ]
    assert set(results["winner_id"]) <= set(winners["player_id"])


def test_dpworld_tour_must_be_a_single_component(monkeypatch):
    rt = _runtime("dpworld")
    schedule = _load("dpworld", "schedule")
    calls = []

    def read(url, *_args, **_kwargs):
        calls.append(url)
        return schedule

    monkeypatch.setattr(rt.FEED, "get", read)
    url = f"{rt.HOST}/dpworld-tour/schedule"
    assert rt._get(url) == schedule
    for segment in ("dpworld-tour/../legends-tour", "dpworld-tour/", "dpworld-tour/players"):
        with pytest.raises(ValueError, match="tour"):
            rt._get(f"{rt.HOST}/{segment}/schedule")
    assert calls == [url]


def test_let_holes_keep_each_entrants_round_context():
    holes = _frame("let", "hole_scores")
    assert holes.n_unique(["player_id", "round", "hole"]) == holes.height
    for player in _load("let", "hole_scores")["scores"]["scores_entry"]:
        for number in range(1, 5):
            card = holes.filter(player_id=int(player["member_no"]), round=number).sort("hole")
            total = player[f"score_R{number}"]
            if total.isdigit():
                scores = [int(s) for s in player[f"hole_scores_R{number}"].split(",") if s]
                deltas = [int(s) for s in player[f"hole_vspars_R{number}"].split(",") if s]
                assert card["hole"].to_list() == list(range(1, 19))
                assert card["par"].to_list() == [s - d for s, d in zip(scores, deltas, strict=True)]
                assert card["score"].to_list() == scores and sum(scores) == int(total)
            else:
                assert card.is_empty()


def test_let_scrubbing_retains_the_public_result_without_caching(monkeypatch):
    raw = _load("let", "results")
    original = _frame("let", "results")
    # Exercise nested casing changes using only a field name and a public value.
    row = raw["result"]["result_entry"][0]
    row["Contact_Email"] = raw["full_name"]
    fake = _answer(monkeypatch, raw)
    cleaned = _runtime("let")._get(f"{_LET}/2026-2016-result-result-PF.json", cache_ttl=3600)
    assert fake.calls[0][2]["cache_ttl"] == 0
    assert "Contact_Email" not in cleaned["result"]["result_entry"][0]
    assert _parser("let", "parse_let_results")(cleaned).equals(original)


def test_lpga_partial_card_preserves_the_other_rounds_and_hole_numbers():
    raw = _load("lpga", "scorecard")
    full = _frame("lpga", "scorecard")
    card = raw["result"]["scorecards"][1]
    card["scores"].pop(4)
    card["holes"].reverse()
    partial = _parser("lpga", "parse_lpga_scorecard")(raw)
    assert partial.select("tournament_id", "entry_id", "player_id").unique().rows() == [(2026077, 208960, 99069)]
    assert partial.n_unique(["player_id", "round", "hole"]) == 71
    assert partial.equals(full.filter(~((pl.col("round") == 2) & (pl.col("hole") == 5))))


def test_lpga_scoring_page_stamps_one_tour_at_a_time(monkeypatch):
    rt = _runtime("lpga")
    raw = _load("lpga", "stat_tables")
    fake = _answer(monkeypatch, raw, raw)
    for index, tour in enumerate(("lpga", "epson")):
        answer = rt._get(f"{rt.HOST}/page/json", {"tour": tour, "section": "scoring"})
        url, sent, _ = fake.calls[index]
        assert url == f"https://www.{('lpga', 'epsontour')[index]}.com/-/page/json"
        assert sent == {"url": "/stats-and-rankings/scoring"}
        assert answer["_request"] == {**sent, "tour": tour}


def test_wagr_tied_players_keep_their_order_and_event_id():
    results = _frame("wagr", "event_results")
    raw = _load("wagr", "event_results")
    entries = raw["eventResultsData"]["eventResults"]["results"]
    assert results.select("event_id", "player_id", "finish_position").rows() == [
        (int(raw["_request"]["event_id"]), p["playerId"], p["finishPosition"]) for p in entries
    ]
    assert results.filter(finish_position="3")["player_id"].to_list() == [34568, 33883, 33944]


def test_wagr_page_rows_must_be_lists_of_the_promised_size(monkeypatch):
    rt = _runtime("wagr")
    url = f"{_WAGR}/events/getEvents"
    raw = _load("wagr", "events")
    # The capture is trimmed. Replay its five real events over two pages.
    events = raw["events"]
    settings = {**raw["eventsTableSettings"], "totalNumberOfEvents": len(events)}
    first = {**raw, "events": events[:-1], "eventsTableSettings": settings}
    last = {**first, "events": events[-1:]}
    monkeypatch.setattr(rt, "PAGE_SIZE", len(events) - 1)
    _answer(monkeypatch, first, last)
    assert rt._get(url, {"year": 2026})["events"] == events
    for invalid in (events[-1], events[-2:], events[:1], [events[-1]["eventId"]]):
        _answer(monkeypatch, first, {**last, "events": invalid})
        with pytest.raises(AssetFetchError):
            rt._get(url, {"year": 2026})
    _answer(monkeypatch, {**first, "eventsTableSettings": {}})
    with pytest.raises(AssetFetchError, match="valid event count"):
        rt._get(url, {"year": 2026})
    _answer(monkeypatch, first, {**last, "eventsTableSettings": raw["eventsTableSettings"]})
    with pytest.raises(AssetFetchError, match="count on page 2"):
        rt._get(url, {"year": 2026})
    fake = _answer(monkeypatch, last)
    assert rt._get(url, {"year": 2026, "pageNumber": 2})["events"] == events[-1:]
    assert len(fake.calls) == 1


def test_dpworld_tour_is_checked_before_any_fetch(monkeypatch):
    fake = _answer(monkeypatch, {})
    with pytest.raises(ValueError, match="tour must be one of dpworld-tour"):
        _runtime("dpworld")._get("https://www.europeantour.com/pga-tour/schedule")
    assert fake.calls == []


def test_dpworld_ranking_points_fall_with_rank():
    for _, table in _frame("dpworld", "rankings").group_by("ranking_id"):
        ranked = table.drop_nulls("rank").sort("rank")
        assert ranked["points"].is_sorted(descending=True) and ranked["player_id"].is_unique().all()


def test_unrivaled_game_agrees_across_its_pages():
    game = {r["team"]: r for r in _frame("unrivaled", "game_summary").iter_rows(named=True)}
    box = _frame("unrivaled", "box_score")
    counts = ["points", "field_goals_made", "free_throws_made", "assists", "steals", "blocks", "fouls"]
    assert set(box["team"]) == set(game)
    for (team,), rows in box.group_by("team"):
        assert rows.select(pl.col(counts).sum()).row(0) == tuple(game[team][c] for c in counts), team
        # the team line also counts rebounds and turnovers credited to no player
        assert all(rows[c].sum() <= game[team][c] for c in ("rebounds", "turnovers")), team
    for row in game.values():
        assert sum(row[f"quarter_{n}"] for n in range(1, 5)) == row["points"]
    last = _frame("unrivaled", "play_by_play").sort("play").row(-1, named=True)
    home = {r["home"]: r["points"] for r in game.values()}
    assert (last["away_score"], last["home_score"]) == (home[False], home[True])


def test_unrivaled_standings_balance():
    table = _frame("unrivaled", "standings")
    assert table["wins"].sum() == table["losses"].sum()
    assert table["points_for"].sum() == table["points_against"].sum()
    assert (table["points_for"] - table["points_against"]).to_list() == table["point_differential"].to_list()


def test_unrivaled_standings_of_another_season_are_refused():
    """The page for ``season=2025`` is the one for 2026, down to the byte."""
    raw, parse = _load("unrivaled", "standings"), _parser("unrivaled", "parse_unrivaled_standings")
    shown = parse(raw)["season"][0]
    assert parse({**raw, lf.REQUEST_KEY: {"season": str(shown)}}).height == parse(raw).height
    with pytest.raises(NoDataError, match=f"the standings of {shown} only, not of {shown - 1}"):
        parse({**raw, lf.REQUEST_KEY: {"season": str(shown - 1)}})
    unnamed = json.loads(json.dumps(raw).replace(f"{shown} Standings", "Standings"))
    assert parse({**unnamed, lf.REQUEST_KEY: {}}).height == parse(raw).height
    with pytest.raises(AssetFetchError, match="does not say of which season"):
        parse({**unnamed, lf.REQUEST_KEY: {"season": str(shown)}})
    other = json.loads(json.dumps(raw).replace(f"{shown} Standings", "Table"))
    with pytest.raises(AssetFetchError, match="no standings table"):
        parse({**other, lf.REQUEST_KEY: {"season": str(shown)}})


# -- the National Lacrosse League and the amateur golf ranking -------------------------------------------------------


def test_nll_match_statistics_agree_with_the_score():
    match = _frame("nll", "match").row(0, named=True)
    final = {match["home_team_id"]: match["home_score"], match["away_team_id"]: match["away_score"]}
    for team in _frame("nll", "match_team_stats").iter_rows(named=True):
        assert (
            sum(team[q] or 0 for q in ("q1", "q2", "q3", "q4", "ot1", "ot2")) == team["score"] == final[team["team_id"]]
        )
    goals = _frame("nll", "match_goals")
    assert dict(goals.group_by("team_id").len().iter_rows()) == final
    assert goals.row(-1, named=True)["home_score"] == match["home_score"]
    players = _frame("nll", "match_player_stats").group_by("team_id").agg(pl.col("goals", "goals_allowed").sum())
    scored = {row["team_id"]: row["goals"] for row in players.iter_rows(named=True)}
    allowed = {row["team_id"]: row["goals_allowed"] for row in players.iter_rows(named=True)}
    assert scored == final
    assert allowed == {match["home_team_id"]: match["away_score"], match["away_team_id"]: match["home_score"]}


def test_nll_penalty_minutes_add_up():
    minutes = {t["team_id"]: t["penalty_minutes"] for t in _frame("nll", "match_team_stats").iter_rows(named=True)}
    called = _frame("nll", "match_penalties").with_columns(pl.col("length").str.extract(r"(\d+)").cast(pl.Int64))
    assert dict(called.group_by("team_id").agg(pl.col("length").sum()).iter_rows()) == minutes


def test_nll_season_is_the_end_year(monkeypatch):
    url, rt = "https://nllstatsapp.aordev.com/", _runtime("nll")
    week = [{"season_id": "200", "matches": [{"id": 450}]}]
    fake = _answer(monkeypatch, week, week, week)
    raw = rt._get(url, {"data_type": "schedule", "season": 2001, "week": None})
    assert fake.calls[0][1] == {"data_type": "schedule", "season_id": "200", "phase": "REG", "mode": "full"}
    assert raw["_request"]["season"] == 2001
    rt._get(url, {"data_type": "schedule", "season": 2001, "phase": "PO", "week": 22})
    assert fake.calls[1][1] == {"data_type": "schedule", "season_id": "200", "phase": "PO", "week": "22"}

    class _Today(dt.date):
        now = dt.date(2026, 8, 31)

        @classmethod
        def today(cls) -> dt.date:
            return cls.now

    monkeypatch.setattr(rt.dt, "date", _Today)
    assert rt._current_season() == 2026
    _Today.now = dt.date(2026, 9, 1)
    assert rt._current_season() == 2027
    with pytest.raises(ValueError, match="phase must be one of"):
        rt._get(url, {"data_type": "schedule", "phase": "PRE"})
    assert len(fake.calls) == 2


@pytest.mark.parametrize(
    "kind, body",
    [
        ("schedule", [{"season_id": "226"}]),
        ("standings", None),
        ("teams", {"map": None}),
        ("players", {"map": None}),
        ("match", {"details": None}),
    ],
)
def test_nll_answer_without_rows_is_no_data(monkeypatch, kind, body):
    _answer(monkeypatch, body)
    with pytest.raises(NoDataError, match=f"no {kind}"):
        _runtime("nll")._get("https://nllstatsapp.aordev.com/", {"data_type": kind, "season": 2027, "match_id": 1})


_WAGR = "https://worldgolfranking2021api.wagr.com/api/wagr"


def test_wagr_round_scores_add_up_to_the_total():
    results = _frame("wagr", "event_results")
    assert results.select((pl.col("round_scores").list.sum() == pl.col("total_score")).all()).item()
    event = _frame("wagr", "event").row(0, named=True)
    assert results["round_scores"].list.len().max() == event["stroke_play_rounds"]
    assert results["event_id"].unique().to_list() == [event["event_id"]]


@pytest.mark.parametrize(
    "route, men, women",
    [
        ("rankings/getRankings", {"rankingsType": "0"}, {"rankingsType": "1"}),
        ("events/getEvents", {"gender": "M"}, {"gender": "F"}),
        ("playernumberones/getPlayerNumberOnes", {"gender": "0"}, {"gender": "1"}),
        ("playersturnedpro/getPlayersTurnedPro", {"gender": "0"}, {"gender": "1"}),
    ],
)
def test_wagr_gender_is_spelled_the_way_each_route_wants(monkeypatch, route, men, women):
    """The API takes the wrong spelling without complaint and answers with the men."""
    rt = _runtime("wagr")
    for gender, want in (("men", men), ("women", women)):
        fake = _answer(monkeypatch, {"events": []})
        raw = rt._get(f"{_WAGR}/{route}", {"gender": gender})
        sent = fake.calls[0][1]
        assert want.items() <= sent.items() and {k for k in sent if k in ("gender", "rankingsType")} == set(want)
        assert raw["_request"]["gender"] == gender
    with pytest.raises(ValueError, match="men or women"):
        rt._get(f"{_WAGR}/{route}", {"gender": "M"})


def test_wagr_reads_every_page_and_only_the_page_asked_for(monkeypatch):
    rt, url = _runtime("wagr"), f"{_WAGR}/events/getEvents"

    def page(*ids: int, total: int = 1001) -> dict[str, Any]:
        return {"events": [{"eventId": i} for i in ids], "eventsTableSettings": {"totalNumberOfEvents": total}}

    fake = _answer(monkeypatch, page(*range(500)), page(*range(500, 1000)), page(1000))
    raw = rt._get(url, {"gender": "men", "year": 2026, "pageNumber": None, "pageSize": 100})
    assert [e["eventId"] for e in raw["events"]] == list(range(1001))
    assert [(c[1]["pageNumber"], c[1]["pageSize"]) for c in fake.calls] == [("1", "500"), ("2", "500"), ("3", "500")]
    fake = _answer(monkeypatch, page(9))
    rt._get(url, {"gender": "men", "year": 2026, "pageNumber": 4, "pageSize": 100})
    assert (fake.calls[0][1]["pageNumber"], fake.calls[0][1]["pageSize"]) == ("4", "100")
    _answer(monkeypatch, page(1, total=5001))
    with pytest.raises(ValueError, match="11 pages of 500"):
        rt._get(url, {"gender": "men", "year": 2026})
    for answers in ([page(1, total=2)], [page(*range(500)), page(), page(1000)]):
        _answer(monkeypatch, *answers)
        with pytest.raises(AssetFetchError, match="of the (2|1001) rows it says it has"):
            rt._get(url, {"gender": "men", "year": 2026})


@pytest.mark.parametrize(
    "stem, url, first",
    [
        (
            "wagr",
            f"{_WAGR}/events/getEvents",
            {"events": [{}] * 500, "eventsTableSettings": {"totalNumberOfEvents": 501}},
        ),
        ("wta", "https://api.wtatennis.com/tennis/players/ranked", {"items": [{}] * 100}),
        ("afl", "https://aflapi.afl.com.au/afl/v2/matches", {"matches": [{}], "meta": {"pagination": {"numPages": 2}}}),
    ],
)
def test_a_later_page_without_content_is_a_failed_fetch(monkeypatch, stem, url, first):
    """HTTP 204 means an empty answer on the first page only: later, rows the source promised are missing."""
    answers = [first]

    def get(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
        if not answers:
            raise lf._rt._NoContent("answered HTTP 204: no content")
        return answers.pop()

    monkeypatch.setattr(lf._rt, "_get", get)
    monkeypatch.setattr(lf.time, "sleep", lambda _s: None)
    with pytest.raises(AssetFetchError, match="page 2 without content"):
        _runtime(stem)._get(url, {})
    assert _runtime(stem)._get(url, {}) == {}


def test_wagr_pages_and_api_share_one_pause():
    rt = _runtime("wagr")
    assert rt.PAGES.feed is rt.FEED
    with rt.PAGES.throttle():
        assert rt.FEED._lock.locked()


def test_a_page_with_only_part_of_its_data_is_a_failed_fetch():
    html = '<script id="__NEXT_DATA__" type="application/json">{"props": {"pageProps": %s}}</script>'
    read = _runtime("wagr").PAGES.readers[0][1]
    assert read(html % '{"eventDetailsData": {}, "eventResultsData": [], "x": 1}') == {
        "eventDetailsData": {},
        "eventResultsData": [],
    }
    assert read(html % '{"eventDetailsData": {}}') is None


def test_a_column_source_that_fails_is_drift_and_not_an_error():
    rows = {"standings_pretty": {"": [{"city": 123, "nickname": "Warriors"}, {"city": "A", "nickname": "B"}]}}
    with pytest.warns(SchemaDriftWarning, match="team"):
        assert _parser("nll", "parse_nll_standings")(rows)["team"].to_list() == [None, "A B"]


class _Sent(Exception):
    """Carries the request a wrapper was about to send."""


@pytest.mark.parametrize("stem", ["nll", "wagr", "wta"])
def test_the_documented_url_is_the_one_the_wrapper_requests(monkeypatch, stem):
    """These runtimes reword the query, so a page built from the wrapper's own arguments would link elsewhere."""

    def stop(url: str, params: dict[str, Any] | None = None, **_: Any) -> None:
        raise _Sent(requests.Request("GET", url, params=params).prepare().url)

    monkeypatch.setattr(lf._rt, "_get", stop)
    doc, home = _DOCS[stem], _DOCS[stem]["getter_module"].split(".")[1]
    module = importlib.import_module(f"sportsdataverse.{home}.{stem}")
    page = (ROOT / "docs" / "docs" / home / "reference" / f"{stem}.md").read_text(encoding="utf-8")
    for ep in doc["endpoints"]:
        if ep.get("host"):
            continue  # a web page: its address has no query
        with pytest.raises(_Sent) as sent:
            getattr(module, f"{stem}_{ep['short']}")(**ep.get("example_args", {}))
        assert f"]({sent.value})" in page, ep["short"]


def test_wagr_unknown_player_and_event_are_no_data(monkeypatch):
    rt = _runtime("wagr")
    _answer(monkeypatch, {"playerId": 0, "name": ""})
    with pytest.raises(NoDataError, match="no player 5"):
        rt._get(f"{_WAGR}/playerprofile/getPlayerById", {"profileId": 5})

    asked = []

    def send(self: Any, method: str, url: str, **kwargs: Any) -> requests.Response:
        asked.append(kwargs["allow_redirects"])
        resp = requests.Response()
        resp.status_code, resp.url = 302, url
        resp.headers["location"] = f"https://sorry.wagr.com/{'404' if '/events/' in url else '500'}.html"
        return resp

    monkeypatch.setattr(requests.Session, "request", send)
    assert rt.SESSION.get("https://www.wagr.com/events/1").status_code == 404
    assert rt.SESSION.get(f"{_WAGR}/playerprofile/getPlayerEvents").status_code == 302
    assert asked == [False, False]


_CRICSHEET = "https://cricsheet.org"


def _cricsheet_answers(monkeypatch: Any, *bodies: bytes) -> list[str]:
    """Serve ``bodies`` in turn to the Cricsheet getter; returns the list its requests are written to."""
    rt, asked, left = _runtime("cricsheet"), [], list(bodies)

    def download(url: str, **_: Any) -> requests.Response:
        asked.append(url)
        resp = requests.Response()
        resp.status_code, resp.url, resp._content = 200, url, left.pop(0)
        return resp

    monkeypatch.setattr(rt, "download", download)
    monkeypatch.setattr(rt, "_kept", None)
    monkeypatch.setattr(lf.time, "sleep", lambda _s: None)
    return asked


def _cricsheet_zip(short: str) -> bytes:
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as z:
        z.writestr("README.txt", "the archive's own notes")
        for match in _load("cricsheet", short)["items"]:
            z.writestr(f"{match['match_id']}.json", json.dumps({k: v for k, v in match.items() if k != "match_id"}))
    return out.getvalue()


def test_cricsheet_innings_add_up_to_the_published_result():
    """A whole women's T20 that was tied and went to a super over (Cricinfo 1543984)."""
    whole = {"items": _load("cricsheet", "innings")["items"][:1]}
    match = _frame("cricsheet", "matches").row(0, named=True)
    innings = _parser("cricsheet", "parse_cricsheet_innings")(whole)
    assert innings["match_id"].unique().to_list() == [match["match_id"]]
    assert (match["result"], match["eliminator"]) == ("tie", "Brisbane Heat")
    assert innings["super_over"].to_list() == [False, False, True, True]
    assert innings["runs"].to_list() == [133, 133, 8, 2] and innings["wickets"].to_list() == [10, 7, 3, 1]
    assert innings["target_runs"].to_list() == [None, 134, None, None]
    balls = _parser("cricsheet", "parse_cricsheet_deliveries")(whole)
    last = balls.group_by("innings", maintain_order=True).last()
    for ours, theirs in (("innings_runs", "runs"), ("innings_wickets", "wickets"), ("innings_balls", "balls")):
        assert last[ours].to_list() == innings[theirs].to_list()
    assert balls.group_by("innings", maintain_order=True).len()["len"].to_list() == innings["deliveries"].to_list()
    assert balls["runs_total"].sum() == innings["runs"].sum()
    wickets = _parser("cricsheet", "parse_cricsheet_wickets")(whole)
    assert wickets["is_wicket"].sum() == innings["wickets"].sum()


def test_cricsheet_a_wide_or_no_ball_is_not_a_ball_of_the_over():
    balls = _frame("cricsheet", "deliveries")
    extra = (pl.col("wides") > 0) | (pl.col("noballs") > 0)
    assert 0 < balls.filter(extra).height < balls.height
    assert balls.select((pl.col("is_legal") == ~extra).all()).item()
    parts = pl.sum_horizontal("wides", "noballs", "byes", "legbyes", "penalty")
    assert balls.select((pl.col("runs_extras") == parts).all()).item()
    assert balls.select((pl.col("runs_total") == pl.col("runs_batter") + pl.col("runs_extras")).all()).item()
    assert balls["penalty"].max() == 5
    assert set(balls["powerplay"].to_list()) == {"mandatory", None}


def test_cricsheet_penalty_runs_count_in_the_total():
    """Bangladesh started 5 for 0 in one Test; New Zealand got 5 after an innings of another."""
    innings = _frame("cricsheet", "innings").filter(pl.col("penalty_runs_before") + pl.col("penalty_runs_after") > 0)
    assert innings["batting_team"].to_list() == ["Bangladesh", "New Zealand"]
    assert innings.select("penalty_runs_before", "penalty_runs_after").rows() == [(5, 0), (0, 5)]
    own = pl.col("runs_batter") + pl.col("runs_extras")
    assert innings.select((pl.col("runs") == own + 5).all()).item()


def test_cricsheet_dismissals_are_credited_to_who_earned_them():
    wickets = _frame("cricsheet", "wickets")
    kinds = dict(wickets.select("kind", pl.struct("is_wicket", "bowler_credited")).iter_rows())
    assert kinds["retired hurt"] == {"is_wicket": False, "bowler_credited": False}
    assert kinds["retired out"] == kinds["timed out"] == {"is_wicket": True, "bowler_credited": False}
    assert kinds["bowled"] == kinds["caught"] == {"is_wicket": True, "bowler_credited": True}
    # two batters out at one ball: Mathews was timed out coming in for the man caught off it
    assert wickets.filter(pl.col("match_id") == 1384429)["ball"].to_list()[:2] == ["24.2", "24.2"]
    unnamed = wickets.filter(pl.col("substitute_fielder") & (pl.col("fielders").list.len() == 0))
    assert unnamed["kind"].to_list() == ["caught"]


def test_cricsheet_match_players_are_in_the_register():
    players = _frame("cricsheet", "match_players")
    assert players["player_id"].null_count() == 0 and players["player_id"].is_unique().all()
    assert players.group_by("team").len()["len"].min() >= 11


def test_cricsheet_reads_one_archive_once(monkeypatch):
    rt, url = _runtime("cricsheet"), f"{_CRICSHEET}/downloads/mlc_json.zip"
    asked = _cricsheet_answers(monkeypatch, _cricsheet_zip("innings"), _cricsheet_zip("wickets"))
    every = rt._get(url, {"gender": None, "match_id": None})
    assert [m["match_id"] for m in every["items"]] == ["1543984", "1453294", "1183534"]
    assert every["items"][-1]["match_id"] == every["items"][2:][0]["match_id"] == "1183534"
    one = rt._get(url, {"match_id": 1453294})
    assert _parser("cricsheet", "parse_cricsheet_matches")(one)["match_id"].to_list() == [1453294]
    with pytest.raises(NoDataError, match="holds no match 5"):
        rt._get(url, {"match_id": 5})
    assert asked == [url]
    rt._get(url, {"gender": "female"})
    assert asked[1:] == [f"{_CRICSHEET}/downloads/mlc_female_json.zip"]
    with pytest.raises(ValueError, match="female or male"):
        rt._get(url, {"gender": "women"})


@pytest.mark.parametrize("path", ["downloads/mlc_json.zip", "register/people.csv", "downloads/"])
def test_cricsheet_waiting_page_is_a_failed_fetch(monkeypatch, path):
    """After many requests in a row the site answers this page with HTTP 200."""
    _cricsheet_answers(monkeypatch, b"<!DOCTYPE html><title>One moment, please...</title>")
    with pytest.raises(AssetFetchError, match="page|other than the register"):
        _runtime("cricsheet")._get(f"{_CRICSHEET}/{path}")


def test_cricsheet_reads_its_download_page_and_registers(monkeypatch):
    page = (FIXTURES / "cricsheet" / "downloads.html").read_bytes()
    register = "\ufeffidentifier,name\r\n09c89765,Emerald Heights\r\n".encode()
    _cricsheet_answers(monkeypatch, page, register)
    rt = _runtime("cricsheet")
    sets = _parser("cricsheet", "parse_cricsheet_datasets")(rt._get(f"{_CRICSHEET}/downloads/"))
    assert sets.select("dataset", "group", "matches", "matches_female", "matches_male", "matches_withheld").rows() == [
        ("recently_added_2", "recent", 23, 4, 19, 0),
        ("tests", "match type", 934, 25, 909, 16),
        ("odis", "match type", 3289, 629, 2660, 162),
        ("all", "match type", 23661, 4816, 18845, 388),
    ]
    names = rt._get(f"{_CRICSHEET}/register/venue_names.csv")
    assert names["items"] == [{"identifier": "09c89765", "name": "Emerald Heights"}]


def test_cricsheet_innings_in_another_format_is_left_out_with_a_warning():
    raw = _load("cricsheet", "innings")
    del raw["items"][1]["innings"][0]["overs"][0]["deliveries"][0]["runs"]
    whole = _frame("cricsheet", "deliveries").schema
    for short in ("innings", "deliveries"):
        with pytest.warns(SchemaDriftWarning, match="1 innings .* match 1453294"):
            got = _parser("cricsheet", f"parse_cricsheet_{short}")(raw)
        assert (1453294, 1) not in got.select("match_id", "innings").rows()
        assert (1453294, 2) in got.select("match_id", "innings").rows()
    assert got.schema == whole
    raw["items"][0]["match_id"] = "wi_1"
    with pytest.warns(SchemaDriftWarning, match="1 matches .* e.g. wi_1"):
        assert _parser("cricsheet", "parse_cricsheet_matches")(raw)["match_id"].to_list() == [1453294, 1183534]


# -- the page readers ----------------------------------------------------------------------------------------------


def test_a_page_without_its_data_is_a_failed_fetch_and_a_204_is_empty(monkeypatch):
    from sportsdataverse import _site_pages

    class Page:
        status_code, text, content, headers, url = 200, "<html><body>Hello</body></html>", b"x", {}, "u"

    monkeypatch.setattr(_site_pages, "download", lambda **_: Page)
    url = "https://www.unrivaled.basketball/standings"
    with pytest.raises(AssetFetchError, match="does not carry its data"):
        _runtime("unrivaled")._get(url)
    monkeypatch.setattr(Page, "status_code", 204)
    assert _runtime("unrivaled")._get(url) == {}


def test_page_readers_find_the_data_and_nothing_else():
    from sportsdataverse import _site_pages as sp

    table = "<h2>Quarter <b>1</b></h2><table><tr><th>A</th></tr><tr><td><a href='/p/x'>1 </a><img alt='Mist'></td></tr></table>"
    assert sp.tables(table) == {
        "tables": [
            {"title": "Quarter 1", "columns": ["A"], "rows": [{"cells": ["1"], "href": "/p/x", "images": ["Mist"]}]}
        ]
    }
    stream = json.dumps('5:["$",{"rows":[{"a":1}],"x":2}]\n')
    assert sp.flight("rows")(f"<script>self.__next_f.push([1,{stream}])</script>") == {"rows": [{"a": 1}]}
    props = json.dumps({"props": {"pageProps": {"keep": 1, "token": "t"}}})
    assert sp.next_props("keep")(f'<script id="__NEXT_DATA__" type="application/json">{props}</script>') == {"keep": 1}
    for read in (sp.tables, sp.articles, sp.flight("rows"), sp.next_props("keep")):
        assert read("<html></html>") is None


_LET = "https://api.euro.ocs-software.com/let/cache/let/2026"


def test_let_holes_and_rounds_add_up_to_the_total():
    board = _frame("let", "leaderboard")
    finished = board.filter(pl.col("status").is_null())
    assert 0 < finished.height < board.height, "one of the sample's players withdrew: rounds, and no total"
    for row in finished.iter_rows(named=True):
        assert sum(row["round_scores"]) == row["score"]
        assert sum(row["rounds_to_par"]) == row["to_par"]
    holes = _frame("let", "hole_scores")
    assert holes.filter(pl.col("score") - pl.col("par") != pl.col("to_par")).height == 0
    totals = holes.group_by("player_id").agg(pl.col("score", "to_par").sum())
    both = totals.join(finished, on="player_id", suffix="_board")
    assert both.height == 1
    assert both["score"].to_list() == both["score_board"].to_list()
    assert both["to_par"].to_list() == both["to_par_board"].to_list()


def test_let_only_played_rounds_have_a_to_par():
    board = _frame("let", "leaderboard")
    played = board["round_scores"].list.len()
    assert played.min() < 4, "one of the sample's players missed the cut"
    assert board["rounds_to_par"].list.len().to_list() == played.to_list()


def test_let_a_malformed_divider_is_no_player():
    raw = _load("let", "results")
    raw["result"]["result_entry"] = [{"pos": []}, {"pos": {}}]
    assert _parser("let", "parse_let_results")(raw).height == 0


def test_let_files_never_reach_the_response_cache(monkeypatch):
    seen = {}

    def get(url, params=None, **kwargs):
        seen.update(kwargs)
        return {"full_name": "A", "_request": {"season": "2026"}}

    monkeypatch.setattr(_runtime("let").FEED, "get", get)
    _runtime("let")._get(f"{_LET}/tmticx", cache_ttl=3600)
    assert seen["cache_ttl"] == 0


def test_let_the_cut_line_splits_the_result():
    results = _frame("let", "results")
    assert results["made_cut"].to_list() == [True, True, True, True, False, None]
    assert results["status"].to_list()[-1] is not None, "a player who withdrew neither made nor missed the cut"
    assert results["qualified"].null_count() == results.height


def test_let_prize_money_is_in_euros_whatever_the_purse():
    """The payouts of a US$5,000,000 tournament add up to 4,164,511: euros, as the file's own word says."""
    results = _frame("let", "results")
    purse = _frame("let", "schedule").filter(pl.col("event_id") == results["event_id"][0]).row(0, named=True)
    assert (purse["purse"], purse["purse_currency"]) == (5_000_000, "USD")
    assert results["currency"].unique().to_list() == ["EUR"]


@pytest.mark.parametrize(
    "text, purse, currency",
    [
        ("US$5,000,000", 5_000_000, "USD"),
        ("USD $4,500.000", 4_500_000, "USD"),
        ("R 2,000,000", 2_000_000, "ZAR"),
        ("€330,000", 330_000, "EUR"),
        ("$650,000", 650_000, "$"),
        ("", None, None),
    ],
)
def test_let_purse_spellings(text, purse, currency):
    entry = {**_load("let", "schedule")["tournaments"]["tournaments_entry"][0], "total_prize_fund": text}
    row = _parser("let", "parse_let_schedule")({"tournaments": {"tournaments_entry": [entry]}}).row(0, named=True)
    assert (row["purse"], row["purse_currency"]) == (purse, currency)


def test_let_a_purse_that_is_no_amount_warns():
    entry = {**_load("let", "schedule")["tournaments"]["tournaments_entry"][0], "total_prize_fund": "$1,300.00"}
    with pytest.warns(SchemaDriftWarning, match="purse"):
        df = _parser("let", "parse_let_schedule")({"tournaments": {"tournaments_entry": [entry]}})
    assert df["purse"][0] is None


def test_let_par_comes_from_the_course_the_player_was_on():
    """A tournament on two courses has one ``course_par``, so the par of a hole is its score less its to par."""
    raw = _load("let", "hole_scores")
    before = _parser("let", "parse_let_hole_scores")(raw)
    after = _parser("let", "parse_let_hole_scores")({**raw, "course_par": {"R1": "3,3,3"}})
    assert after.equals(before)


@pytest.mark.parametrize(
    "short, change, column",
    [("tee_times", {"draw_date": "soon"}, "tee_time"), ("hole_scores", {"hole_vspars_R1": "x,x"}, "par")],
)
def test_let_a_malformed_date_or_hole_warns_and_keeps_the_rows(short, change, column):
    raw = _load("let", short)
    for entry in raw["scores"]["scores_entry"] if short == "hole_scores" else [raw]:
        entry.update(change)
    with pytest.warns(SchemaDriftWarning, match=column):
        df = _parser("let", f"parse_let_{short}")(raw)
    assert df.height == _frame("let", short).height
    assert df[column].null_count() > 0


def test_let_contacts_and_keys_are_dropped_at_any_depth(monkeypatch):
    """The field names are the site's own; the values here are made up."""
    private = ["tel", "addr1", "course_fax", "course_manager", "company_name", "tm_passcode", "mos_bank_iban"]
    private += ["mk_api_client", "sms_user", "youtube_key", "contact_email", "caddies", "ad_files", "medianet"]
    body = {"full_name": "A", "prize_funds": {"fund": [{"fund_name": "F", **dict.fromkeys(private, "x")}]}}
    _answer(monkeypatch, {**body, **dict.fromkeys(private, "x")})
    got = _runtime("let")._get(f"{_LET}/2026-1918-tmticx.json")
    assert got == {
        "full_name": "A",
        "prize_funds": {"fund": [{"fund_name": "F"}]},
        "_request": {"season": "2026", "event": "1918"},
    }


def test_let_an_empty_answer_or_another_player_is_no_data(monkeypatch):
    """The site answers ``{}`` for a missing file, and the start of an id with the first player it fits."""
    rt = _runtime("let")
    _answer(monkeypatch, {}, {"member": "101234"}, {"member": "912606"})
    with pytest.raises(NoDataError, match="no file"):
        rt._get(f"{_LET}/2026-ooms-oom-ZZ.json")
    with pytest.raises(NoDataError, match="no player 1 "):
        rt._get(f"{_LET}/2026-players-1")
    assert rt._get(f"{_LET}/2026-players-912606")["member"] == "912606"


def test_let_every_route_stamps_what_it_was_asked(monkeypatch):
    asked = {
        "tmticx": {},
        "2026-ooms-oom-PT.json": {"table": "PT"},
        "2026-stats-stats-X1.json": {"statistic": "X1"},
        "2026-TM01-tmticx.json": {"event": "TM01"},
        "2026-1918-result-result-PF.json": {"event": "1918"},
        "2026-1918-scores-latest.json": {"event": "1918"},
        "2026-1918-draw-R2-draw.json": {"event": "1918", "round": "2"},
    }
    _answer(monkeypatch, *[{"x": 1}] * len(asked))
    for route, stamp in asked.items():
        assert _runtime("let")._get(f"{_LET}/{route}")["_request"] == {"season": "2026", **stamp}


# -- Women's Pro Baseball League ------------------------------------------------------------------------------------


_WPBL = "https://stats.womensprobaseballleague.com/v1"


def test_wpbl_readings_of_one_game_agree():
    """Los Angeles 10, New York 8 on 2026-08-01, the same totals as Retrosheet's edition of the game."""
    line = {r["team_id"]: r for r in _frame("wpbl", "line_score").iter_rows(named=True)}
    game = _frame("wpbl", "schedule").row(0, named=True)
    assert [line[game[f"{side}_team_id"]]["runs"] for side in ("away", "home")] == [10, 8]
    batting, pitching, fielding = (_frame("wpbl", s) for s in ("batting", "pitching", "fielding"))
    plays, pitches = _frame("wpbl", "play_by_play"), _frame("wpbl", "pitches")
    for team_id, row in line.items():
        assert len(row["runs_by_inning"]) == game["innings"] and sum(row["runs_by_inning"]) == row["runs"]
        own, theirs = pl.col("team_id") == team_id, pl.col("team_id") != team_id
        assert batting.filter(own).select(pl.sum("runs", "hits")).row(0) == (row["runs"], row["hits"])
        assert pitching.filter(theirs).select(pl.sum("runs", "hits")).row(0) == (row["runs"], row["hits"])
        assert fielding.filter(own)["errors"].sum() == row["errors"]
        batted = plays.filter(pl.col("batting_team_id") == team_id)
        assert (batted["runs_scored"].sum(), batted["is_hit"].sum()) == (row["runs"], row["hits"])
    thrown = pitches.group_by("pitcher_id").agg(n=pl.len(), k=pl.col("is_strike").sum())
    lines = pitching.join(thrown, left_on="player_id", right_on="pitcher_id")
    assert lines.height == pitching.height
    assert lines["n"].to_list() == lines["pitches"].to_list()
    assert lines["k"].to_list() == lines["strikes"].to_list()


def test_wpbl_schedule_reads_the_status_text():
    games = _frame("wpbl", "schedule").select("status", "is_final", "innings", "home_score").rows()
    assert [g[1:3] for g in games] == [(True, 7), (True, 8), (True, 6), (False, None)]
    assert games[-1] == ("Not Started", False, None, None), "the feed sends 0 to 0 for a game that was not played"


def test_wpbl_season_rates_are_worked_out_from_the_counts():
    """The feed sends 0 for total bases, plate appearances and slugging. ERA is per seven innings, the game's length."""
    raw = _load("wpbl", "team_stats")
    row = _frame("wpbl", "team_stats").row(0, named=True)
    singles = row["hits"] - row["doubles"] - row["triples"] - row["home_runs"]
    bases = singles + 2 * row["doubles"] + 3 * row["triples"] + 4 * row["home_runs"]
    assert row["total_bases"] == bases and row["slugging_percentage"] == round(bases / row["at_bats"], 3)
    assert row["ops"] == pytest.approx(row["on_base_percentage"] + row["slugging_percentage"], abs=0.0011)
    assert row["era"] == round(row["earned_runs"] * 21 / row["outs_pitched"], 2)
    assert "ops" in json.dumps(raw) and row["ops"] != row["on_base_percentage"]


def test_wpbl_schedule_reads_every_page(monkeypatch):
    """Left alone, the feed cuts the list at 50 games and does not say so."""
    whole = [{"game_id": str(n)} for n in range(203)]
    fake = _answer(monkeypatch, {"games": whole[:200], "count": 200}, {"games": whole[200:], "count": 3})
    raw = _runtime("wpbl")._get(f"{_WPBL}/games", {"season_id": "s"})
    assert [g["game_id"] for g in raw["games"]] == [g["game_id"] for g in whole] and raw["count"] == 203
    assert [c[1] for c in fake.calls] == [
        {"season_id": "s", "limit": "200"},
        {"season_id": "s", "limit": "200", "offset": "200"},
    ]
    assert raw["_request"] == {"season_id": "s", "limit": "200"}
    fake = _answer(monkeypatch, {"games": whole[:200], "count": 200}, {"games": [], "count": 0})
    _runtime("wpbl")._get(f"{_WPBL}/games", {"offset": 100})
    assert [c[1]["offset"] for c in fake.calls] == ["100", "300"], "a caller's start carries into the next page"


def test_wpbl_every_home_run_is_a_scoring_play():
    """The feed leaves the batter out of a home run, so it marks a solo one as a play without a run."""
    raw = _load("wpbl", "play_by_play")
    solo = [p["sequence"] for p in raw["boxscore"]["plays"] if p["event_type"] == "home_run" and not p["runs_scored"]]
    plays = _frame("wpbl", "play_by_play")
    assert solo and plays.filter(pl.col("play").is_in(solo)).select("runs_scored", "is_scoring_play").rows() == [
        (1, True)
    ] * len(solo)
    assert plays.filter("is_scoring_play")["runs_scored"].min() == 1
    assert plays.filter(~pl.col("is_scoring_play"))["runs_scored"].max() == 0


def test_wpbl_plays_survive_a_list_where_an_id_belongs():
    raw = _load("wpbl", "play_by_play")
    team = raw["boxscore"]["teams"][0]
    team["id"], team["players"][0]["id"], team["players"][1]["name"] = ["x"], ["y"], ["z"]
    raw["boxscore"]["plays"][0].update(team_id=["x"], batter_name=["z"])
    parse = importlib.import_module("sportsdataverse.baseball.wpbl.wpbl_parsers").parse_wpbl_play_by_play
    with pytest.warns(SchemaDriftWarning, match="batting_team_id"):
        assert parse(raw).height == _frame("wpbl", "play_by_play").height


def test_wpbl_an_empty_list_is_no_data_and_one_object_is_not(monkeypatch):
    _answer(monkeypatch, {"games": [], "count": 0}, {"players": [], "count": 0}, {"player": {"player_id": "p"}})
    get = _runtime("wpbl")._get
    with pytest.raises(NoDataError, match="no games for season_id=nope"):
        get(f"{_WPBL}/games", {"season_id": "nope"})
    with pytest.raises(NoDataError, match="no players for team_id=nope"):
        get(f"{_WPBL}/teams/nope/players")
    assert get(f"{_WPBL}/players/p")["_request"] == {"player_id": "p"}


def test_wpbl_pitch_counts_match_the_play_text():
    """The text of a play carries the count its last pitch was thrown on: ``walked (3-2 BBBKFB)``."""
    pitches = _frame("wpbl", "pitches")
    assert pitches["pitch_result"].null_count() == 0, "every code has a meaning"
    plays = _frame("wpbl", "play_by_play").select("play", "description")
    last = pitches.filter("is_last_pitch").join(plays, on="play")
    text = last["description"].str.extract_groups(r"\((\d)-(\d)(?: |\))").struct.unnest().cast(pl.Int64)
    assert text.height > 60 and text.null_count().row(0) == (0, 0)
    assert text.rows() == last.select("balls", "strikes").rows()


def test_cricsheet_empty_delivery_slot_keeps_the_remaining_innings():
    raw = _load("cricsheet", "innings")
    innings = _parser("cricsheet", "parse_cricsheet_innings")
    expected = innings(raw)
    balls = raw["items"][0]["innings"][0]["overs"][0]["deliveries"]
    assert len(balls) > 1
    balls.insert(1, None)
    assert innings(raw).equals(expected)
