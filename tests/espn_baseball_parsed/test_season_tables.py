"""The season, team, ranking and player tables against baseballr's output, over the same ESPN bytes.

``tests/fixtures/espn_baseball_parsed/r/`` holds baseballr's own output for every call here
(``record_r.R``). A table is compared column by column; where baseballr is wrong the test names
the fault and asserts against ESPN's payload.
"""

from __future__ import annotations

import copy
from typing import Any

import polars as pl
import pytest

from sportsdataverse import mlb
from sportsdataverse.baseball import _espn_baseball_parsed as parsed
from sportsdataverse.baseball import _espn_baseball_season_tables as tables
from sportsdataverse.baseball import college_baseball
from sportsdataverse.baseball.college_baseball import college_baseball_espn_season_tables as college_module
from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.mlb import mlb_espn_season_tables as mlb_module
from tests.espn_baseball_parsed._fixtures import assert_matches_r, offline_espn, payload, r_output  # noqa: F401

CORE = "https://sports.core.api.espn.com/v2/sports/baseball/leagues"
MODULES = {"mlb": mlb, "college_baseball": college_baseball}

#: ``(league, table, arguments, the recorded R call, schema)`` where every column agrees.
PARITY = [
    ("mlb", "athletes_index", (2025, 150), "2025__150", tables.ATHLETES_INDEX_SCHEMA),
    ("mlb", "coaches", (2025,), "2025", tables.COACHES_SCHEMA),
    ("mlb", "draft_status", (2025,), "2025", tables.DRAFT_STATUS_SCHEMA),
    ("mlb", "futures", (2026,), "2026", tables.FUTURES_SCHEMA),
    ("mlb", "player_eventlog_v2", (33192, 2025), "33192__2025", tables.EVENTLOG_SCHEMA),
    ("mlb", "season_leaders", (2025, 2), "2025__2", tables.SEASON_LEADERS_SCHEMA),
    ("mlb", "season_leaders", (2025, 3), "2025__3", tables.SEASON_LEADERS_SCHEMA),
    ("mlb", "season_ranking", (1, 2013), "1__2013", tables.SEASON_RANKING_SCHEMA),
    ("mlb", "season_rankings", (2013,), "2013", tables.SEASON_RANKINGS_SCHEMA),
    ("mlb", "team_depthchart", (10, 2025), "10__2025", tables.DEPTHCHART_SCHEMA),
    ("mlb", "team_record_detail", (10, 2025, 0), "10__2025__0", tables.RECORD_DETAIL_SCHEMA),
    ("mlb", "team_season_profile", (10, 2025), "10__2025", tables.SEASON_PROFILE_SCHEMA),
    ("mlb", "team_season_statistics", (10, 2025), "10__2025", tables.SEASON_STATISTICS_SCHEMA),
    ("mlb", "week_ranking", (1, 5, 2013), "1__5__2013", tables.WEEK_RANKING_SCHEMA),
    ("mlb", "week_rankings", (5, 2013), "5__2013", tables.WEEK_RANKINGS_SCHEMA),
    ("college_baseball", "season_ranking", (10543, 2025), "10543__2025", tables.SEASON_RANKING_SCHEMA),
    ("college_baseball", "season_rankings", (2025,), "2025", tables.SEASON_RANKINGS_SCHEMA),
    ("college_baseball", "team_record_detail", (199, 2025, 0), "199__2025__0", tables.RECORD_DETAIL_SCHEMA),
    ("college_baseball", "team_season_profile", (199, 2025), "199__2025", tables.SEASON_PROFILE_SCHEMA),
    ("college_baseball", "team_season_roster", (199, 2025), "199__2025", tables.SEASON_ROSTER_SCHEMA),
    ("college_baseball", "team_season_statistics", (199, 2016), "199__2016", tables.SEASON_STATISTICS_SCHEMA),
    ("college_baseball", "week_ranking", (10543, 5, 2025), "10543__5__2025", tables.WEEK_RANKING_SCHEMA),
    ("college_baseball", "week_rankings", (5, 2025), "5__2025", tables.WEEK_RANKINGS_SCHEMA),
]


def _call(league: str, table: str, *args: Any, **kwargs: Any) -> Any:
    return getattr(MODULES[league], f"espn_{league}_{table}")(*args, **kwargs)


def _r(stem: str) -> pl.DataFrame:
    """baseballr's output; its nested ``franchise.*`` data-frame names read as the other columns do."""
    frame = r_output(stem)
    assert frame is not None and frame.height > 0
    frame.columns = parsed._janitor_names(frame.columns)
    return frame


@pytest.mark.parametrize(("league", "table", "args", "recorded", "schema"), PARITY)
def test_matches_baseballr(offline_espn, league, table, args, recorded, schema):  # noqa: F811
    got = _call(league, table, *args)
    assert_matches_r(got, _r(f"espn_{league}_{table}__{recorded}"))
    assert dict(got.schema) == schema


@pytest.mark.parametrize(
    ("args", "recorded"), [((10, 2025), "10__2025"), ((10, 2025, "postseason", True), "10__2025__postseason__TRUE")]
)
def test_team_stats_match_baseballr(offline_espn, args, recorded):  # noqa: F811
    """Every column but the ``logos_*`` tags and sizes of ESPN's further logos, which are left out."""
    got, want = _call("mlb", "team_stats", *args), _r(f"espn_mlb_team_stats__{recorded}")
    assert_matches_r(got, want.select([col for col in want.columns if not col.startswith("logos_")]))
    assert got.height == 1 and len(got.columns) == 187
    documented = tables.TEAM_STATS_SCHEMA
    assert {col: got.schema[col] for col in documented} == documented
    assert {got.schema[col] for col in got.columns if col not in documented} == {pl.Float64}
    kind = "types/3/teams/10/statistics/0" if len(args) > 2 else "types/2/teams/10/statistics"
    assert offline_espn == [f"{CORE}/mlb/seasons/2025/{kind}", f"{CORE}/mlb/seasons/2025/teams/10"]


@pytest.mark.parametrize(
    ("league", "table", "args", "recorded", "schema"),
    [
        ("mlb", "team_current_roster", (10,), "__10", tables.CURRENT_ROSTER_SCHEMA),
        ("college_baseball", "teams", (), "", tables.TEAMS_SCHEMA),
    ],
)
def test_site_tables_match_baseballr(offline_espn, league, table, args, recorded, schema):  # noqa: F811
    got = _call(league, table, *args)
    assert_matches_r(got, _r(f"espn_{league}_{table}{recorded}"))
    assert {col: got.schema[col] for col in schema} == schema


def test_player_contract_adds_bonus_and_signed_through(offline_espn):  # noqa: F811
    """baseballr's columns, then the two ESPN fills for baseball that baseballr has no column for."""
    got, want = _call("mlb", "player_contract", 33192, 2017), _r("espn_mlb_player_contract__33192__2017")
    assert_matches_r(got.select(want.columns), want)
    assert dict(got.schema) == tables.CONTRACT_SCHEMA
    assert got.columns[len(want.columns) :] == ["bonus", "signed_through"]
    raw = payload(offline_espn[0])
    assert got.row(0, named=True)["bonus"] == raw["bonus"]
    assert got.row(0, named=True)["signed_through"] == raw["signedThrough"]


def test_team_season_roster_reads_every_athlete(offline_espn):  # noqa: F811
    """baseballr stops at 200 (``R/espn_baseball_team_deep_helpers.R:203``); ESPN lists 274."""
    got, want = _call("mlb", "team_season_roster", 10, 2025), _r("espn_mlb_team_season_roster__10__2025")
    raw = payload(offline_espn[0])
    assert want.height == 200 and got.height == raw["count"] == 274
    assert_matches_r(got.head(200), want)
    assert got["athlete_id"].n_unique() == 274


def test_freeagents_read_each_record(offline_espn):  # noqa: F811
    """baseballr never follows the list's links, so all but ``season`` is null in its 25 rows, one page's worth."""
    got, want = _call("mlb", "freeagents", 2008, limit=5), _r("espn_mlb_freeagents__2008")
    assert got.columns == want.columns and dict(got.schema) == tables.FREEAGENTS_SCHEMA
    assert want.height == 25 and want.drop("season").null_count().row(0) == (25,) * 9
    assert len(offline_espn) == 6 and offline_espn[0].endswith("/seasons/2008/freeagents?limit=1000&page=1")
    records = [payload(f"{CORE}/mlb/seasons/2008/freeagents/{i}") for i in got["athlete_id"]]
    assert got.height == 5
    assert got["status"].to_list() == [record["type"]["name"] for record in records]
    assert got["contract_value"].to_list() == [record["contract"]["salary"] for record in records]
    for column, key in (("prior_team_id", "previousTeam"), ("signed_team_id", "signingTeam")):
        links = [record.get(key, {}).get("$ref") for record in records]
        assert [None if link is None else int(link.split("?")[0].rsplit("/", 1)[1]) for link in links] == got[
            column
        ].to_list()


def test_a_failed_record_keeps_its_id(offline_espn, monkeypatch, caplog):  # noqa: F811
    fake = parsed._espn_json
    whole = _call("mlb", "coaches", 2025)
    lost = whole["coach_id"][3]

    def flaky(url: str, **kwargs: Any) -> Any:
        if url.endswith(f"/coaches/{lost}"):
            raise AssetFetchError("HTTP 500")
        return fake(url, **kwargs)

    monkeypatch.setattr(parsed, "_espn_json", flaky)
    got = _call("mlb", "coaches", 2025)
    assert got["coach_id"].equals(whole["coach_id"])
    assert set(got.row(3)) == {lost, None}
    assert got.filter(pl.col("coach_id") != lost).equals(whole.filter(pl.col("coach_id") != lost))
    assert "espn_mlb_coaches: skipped 1 of 30" in caplog.text


def test_every_record_failing_raises(offline_espn, monkeypatch):  # noqa: F811
    fake = parsed._espn_json

    def down(url: str, **kwargs: Any) -> Any:
        if "/coaches/" in url:
            raise AssetFetchError("HTTP 500")
        return fake(url, **kwargs)

    monkeypatch.setattr(parsed, "_espn_json", down)
    with pytest.raises(AssetFetchError, match="espn_mlb_coaches: all 30"):
        _call("mlb", "coaches", 2025)


def test_a_core_list_is_read_page_by_page(offline_espn):  # noqa: F811
    pages = [f"{CORE}/mlb/seasons/2025/athletes?limit=1000&page={n}" for n in (1, 2)]
    assert _call("mlb", "athletes_index", 2025, 1000).height == 1000
    assert offline_espn == pages[:1]
    got = _call("mlb", "athletes_index", 2025, 1500)
    assert offline_espn[1:] == pages
    links = [item["$ref"] for page in pages for item in payload(page)["items"]][:1500]
    assert got["ref_url"].to_list() == links and got["athlete_id"].n_unique() == 1500


EMPTY = {
    (lambda p: tables.season_rankings(p, "mlb", 2025)): tables.SEASON_RANKINGS_SCHEMA,
    (lambda p: tables.season_ranking(p, "mlb", 2025, 1)): tables.SEASON_RANKING_SCHEMA,
    (lambda p: tables.week_rankings(p, "mlb", 2025, 2, 5)): tables.WEEK_RANKINGS_SCHEMA,
    (lambda p: tables.week_ranking(p, "mlb", 2025, 2, 5, 1)): tables.WEEK_RANKING_SCHEMA,
    (lambda p: tables.season_leaders(p, "mlb", 2025, 2)): tables.SEASON_LEADERS_SCHEMA,
    (lambda p: tables.futures(p, "mlb", 2025)): tables.FUTURES_SCHEMA,
    (lambda p: tables.draft_status(p, "mlb", 2025)): tables.DRAFT_STATUS_SCHEMA,
    (lambda p: tables.coaches([])): tables.COACHES_SCHEMA,
    (lambda p: tables.freeagents(2025, [])): tables.FREEAGENTS_SCHEMA,
    (lambda p: tables.athletes_index([])): tables.ATHLETES_INDEX_SCHEMA,
    (lambda p: tables.player_eventlog(p, "mlb", 1, 2025)): tables.EVENTLOG_SCHEMA,
    (lambda p: tables.player_contract(p, "mlb", 1, 2025)): tables.CONTRACT_SCHEMA,
    (lambda p: tables.team_depthchart(p, "mlb", 1, 2025)): tables.DEPTHCHART_SCHEMA,
    (lambda p: tables.team_season_roster([], "mlb", 1, 2025)): tables.SEASON_ROSTER_SCHEMA,
    (lambda p: tables.team_season_statistics(p, "mlb", 1, 2025, 2)): tables.SEASON_STATISTICS_SCHEMA,
    (lambda p: tables.team_record_detail(p, "mlb", 1, 2025, 0, 2)): tables.RECORD_DETAIL_SCHEMA,
    (lambda p: tables.team_season_profile(p, 2025)): tables.SEASON_PROFILE_SCHEMA,
    (lambda p: tables.team_stats(p, p)): tables.TEAM_STATS_SCHEMA,
    tables.team_current_roster: tables.CURRENT_ROSTER_SCHEMA,
    tables.teams: tables.TEAMS_SCHEMA,
}


@pytest.mark.parametrize(("parse", "schema"), EMPTY.items())
def test_an_empty_payload_keeps_the_schema(parse, schema):
    got = parse({})
    assert got.height == 0 and dict(got.schema) == schema


def _spoiled(node: Any) -> list[Any]:
    """Copies of a payload, each with one top-level container replaced by the wrong kind of value."""
    out = []
    for key, value in node.items():
        if isinstance(value, (dict, list)):
            for wrong in ("x", 7, None, [None, "x"], {"a": 1}):
                broken = copy.copy(node)
                broken[key] = wrong
                out.append(broken)
    return out


@pytest.mark.parametrize(
    ("league", "table", "args", "schema"),
    [(*row[:3], row[4]) for row in PARITY]
    + [
        ("mlb", "player_contract", (33192, 2017), tables.CONTRACT_SCHEMA),
        ("mlb", "team_current_roster", (10,), tables.CURRENT_ROSTER_SCHEMA),
        ("mlb", "team_stats", (10, 2025), tables.TEAM_STATS_SCHEMA),
        ("college_baseball", "teams", (), tables.TEAMS_SCHEMA),
    ],
)
def test_malformed_containers_read_as_missing(offline_espn, monkeypatch, league, table, args, schema):  # noqa: F811
    _call(league, table, *args)
    bodies = {url: payload(url) for url in set(offline_espn)}
    target = offline_espn[0]
    for broken in _spoiled(bodies[target]):
        served = {**bodies, target: broken}
        monkeypatch.setattr(parsed, "_espn_json", lambda url, served=served, **kwargs: served.get(url, {}))
        assert set(schema) <= set(_call(league, table, *args).columns)


def test_defaults_to_the_most_recent_season(offline_espn, monkeypatch):  # noqa: F811
    monkeypatch.setattr(mlb_module, "most_recent_mlb_season", lambda: 2013)
    assert _call("mlb", "season_rankings")["season"].to_list() == [2013]

    class Day(college_module.date):
        month_now = 2

        @classmethod
        def today(cls):
            return cls(2026, cls.month_now, 1)

    monkeypatch.setattr(college_module, "date", Day)
    assert college_module._season(None) == 2026 and college_module._season(2016) == 2016
    Day.month_now = 1
    assert college_module._season(None) == 2025
    assert _call("college_baseball", "season_rankings")["season"].unique().to_list() == [2025]


def test_errors_reach_the_caller(monkeypatch):
    def missing(url: str, **kwargs: Any) -> Any:
        raise NoDataError(f"HTTP 404 for {url}")

    monkeypatch.setattr(parsed, "_espn_json", missing)
    with pytest.raises(NoDataError):
        _call("college_baseball", "team_season_statistics", 199, 2025)
    with pytest.raises(ValueError, match="season_type must be"):
        _call("mlb", "team_stats", 10, 2025, "preseason")


def test_ids_stay_one_path_segment(monkeypatch):
    seen: list[str] = []
    monkeypatch.setattr(parsed, "_espn_json", lambda url, **kwargs: seen.append(url) or {})
    _call("mlb", "team_current_roster", "10/../19?x=1")
    _call("mlb", "team_season_profile", "10/../19", 2025)
    assert seen[0].endswith("/mlb/teams/10%2F..%2F19%3Fx%3D1?enable=roster")
    assert seen[1].endswith("/mlb/seasons/2025/teams/10%2F..%2F19")


def test_exports_and_pandas(offline_espn):  # noqa: F811
    assert len(mlb_module.__all__) == 19 and len(college_module.__all__) == 9
    for module, package in ((mlb_module, mlb), (college_module, college_baseball)):
        assert all(getattr(package, name) is getattr(module, name) for name in module.__all__)
    frame = _call("mlb", "team_depthchart", 10, 2025, return_as_pandas=True)
    assert str(frame["athlete_id"].dtype).startswith("int64") and len(frame) == 72
