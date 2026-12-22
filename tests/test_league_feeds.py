"""Offline tests for the league feed families (NASCAR, MotoGP, UFC, World Rugby, NCAA.com, ...).

Every family is one ``LeagueFeed`` getter and one column table per frame (``sportsdataverse/_league_feeds.py``), so
the contract is tested once over all of them, on a trimmed real capture per endpoint, and then each family's own
arithmetic and joins.
"""

from __future__ import annotations

import datetime as dt
import importlib
import json
from pathlib import Path
from typing import Any

import pandas as pd
import polars as pl
import pytest
import yaml

from sportsdataverse import _league_feeds as lf
from sportsdataverse.errors import AssetFetchError, SchemaDriftWarning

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
