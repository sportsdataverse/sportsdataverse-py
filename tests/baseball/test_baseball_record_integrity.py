"""Cross-table checks for captured college games and women's professional leagues."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from sportsdataverse.baseball import college_baseball as college
from sportsdataverse.baseball._espn_baseball_parsed import helper_espn_baseball_player_box
from sportsdataverse.baseball.ausl import ausl, ausl_parsers, ausl_runtime
from sportsdataverse.baseball.college_baseball_constants import get_college_baseball_constants
from sportsdataverse.baseball.wpbl import wpbl_parsers, wpbl_runtime
from sportsdataverse.errors import AssetFetchError, SchemaDriftWarning
from tests.espn_baseball_parsed._fixtures import (
    offline_espn,  # noqa: F401
    payload,
    summary_payload,
)


def _load(name: str) -> dict:
    return json.loads((Path(__file__).parents[1] / "fixtures" / f"{name}.json").read_bytes())


@pytest.mark.parametrize("scope", ["player", "team"])
def test_ausl_pitching_denominators_are_seven_innings(scope):
    raw = _load(f"ausl/{scope}_pitching")
    parser = getattr(ausl_parsers, f"parse_ausl_{scope}_pitching")
    frame = parser(raw)
    table = raw["tables"][0]
    assert frame.height == len(table["rows"])
    for entry, row in zip(table["rows"], frame.rows(named=True)):
        cells = dict(zip(table["columns"], entry["cells"], strict=True))
        innings, outs = cells["IP"].split(".")
        assert row["outs_recorded"] == 3 * int(innings) + int(outs)
        assert row["strikeouts"] == int(cells["SO"])
        assert row["earned_run_average"] == pytest.approx(21 * int(cells["ER"]) / row["outs_recorded"], abs=0.005)

    # Damage only the fractional suffix of one captured row. Three extra outs would invent a whole inning.
    ip = table["columns"].index("IP")
    first = table["rows"][0]["cells"]
    first[ip] = first[ip].split(".")[0] + ".3"
    with pytest.warns(SchemaDriftWarning, match="outs_recorded"):
        damaged = parser(raw)
    assert damaged["outs_recorded"][0] is None and damaged["innings_pitched"][0] == first[ip]
    assert damaged.slice(1).equals(frame.slice(1))


@pytest.mark.parametrize("scope", ["team", "player"])
@pytest.mark.parametrize("discipline", ["pitching", "batting", "fielding"])
def test_ausl_team_and_player_pages_use_distinct_paths(monkeypatch, scope, discipline):
    key = f"{scope}_{discipline}"
    raw = _load(f"ausl/{key}")
    page = f"team/{discipline}" if scope == "team" else discipline
    path = "stats" if page == "batting" else f"stats/{page}"

    def replay(url, params=None, **kwargs):
        assert url == f"https://theausl.com/2026/{path}"
        return {"tables": raw["tables"], "_request": ausl_runtime.FEED.path_args(url)}

    monkeypatch.setattr(ausl_runtime.FEED, "get", replay)
    assert getattr(ausl, f"ausl_{key}")(season=2026, return_parsed=False) == raw


def test_wpbl_every_pitch_is_attached_to_its_source_play_and_batting_team():
    raw = _load("wpbl/pitches")
    pitches = wpbl_parsers.parse_wpbl_pitches(raw)
    plays = wpbl_parsers.parse_wpbl_play_by_play(_load("wpbl/play_by_play"))
    lines = wpbl_parsers.parse_wpbl_line_score(_load("wpbl/line_score"))
    game = raw["boxscore"]["game_id"]
    assert lines["game_id"].unique().to_list() == [game]
    assert set(plays["batting_team_id"]) == set(lines["team_id"])
    keys = ["game_id", "play", "inning", "half", "batting_team_id"]
    assert pitches.select(*keys, "pitch_number", "pitch_code").rows() == [
        (game, play["sequence"], play["inning"], play["half"], play["team_id"], number, code)
        for play in raw["boxscore"]["plays"]
        for number, code in enumerate(play["pitch_sequence"] or "", 1)
    ]
    assert pitches.filter("is_last_pitch").select(keys).rows() == plays.filter(plays["pitches"] > 0).select(keys).rows()


def test_wpbl_schedule_can_reuse_a_first_page_without_appending_to_it(monkeypatch):
    raw = _load("wpbl/schedule")
    first = {**raw, "games": raw["games"][:2], "count": 2}
    offsets = []

    def replay(url, query, **kwargs):
        offset = query.get("offset", 0)
        offsets.append(offset)
        return first if offset == 0 else {"games": raw["games"][offset : offset + 2]}

    monkeypatch.setattr(wpbl_runtime, "PAGE_SIZE", 2)
    monkeypatch.setattr(wpbl_runtime.FEED, "get", replay)
    for _ in range(2):
        result = wpbl_runtime._get("https://stats.womensprobaseballleague.com/v1/games")
        assert result["games"] == raw["games"] and result["count"] == len(raw["games"])
        assert first["games"] == raw["games"][:2] and first["count"] == 2
    assert offsets == [0, 2, 4, 0, 2, 4]


def test_wpbl_repeated_schedule_page_is_a_failed_fetch(monkeypatch):
    raw = _load("wpbl/schedule")
    monkeypatch.setattr(wpbl_runtime, "PAGE_SIZE", len(raw["games"]))
    monkeypatch.setattr(wpbl_runtime.FEED, "get", lambda *args, **kwargs: raw)
    with pytest.raises(AssetFetchError, match="repeated page 1"):
        wpbl_runtime._get("https://stats.womensprobaseballleague.com/v1/games")


@pytest.mark.parametrize("athlete", [52628, 54809])
def test_college_statistics_belong_to_the_requested_athlete(offline_espn, athlete):  # noqa: F811
    frame = college.espn_college_baseball_game_player_box(401675653, 199, athlete)
    source = payload(offline_espn[0])
    assert f"/athletes/{athlete}?" in source["athlete"]["$ref"]
    assert frame.select("team_id", "athlete_id", "category_name", "stat_name", "value").rows() == [
        (199, athlete, category["name"], stat["name"], stat["value"])
        for category in source["splits"]["categories"]
        for stat in category["stats"]
    ]


def test_college_participation_keeps_the_source_team_and_role():
    raw = summary_payload("college_baseball", 401675653)
    frame = helper_espn_baseball_player_box(raw)
    assert frame.select("team_id", "stat_group", "athlete_id").rows() == [
        (int(team["team"]["id"]), role["type"], int(player["athlete"]["id"]))
        for team in raw["boxscore"]["players"]
        for role in team["statistics"]
        for player in role["athletes"]
    ]


def test_weekly_ranking_is_not_the_season_index(offline_espn):  # noqa: F811
    season = college.espn_college_baseball_season_ranking(10543, 2025)
    week = college.espn_college_baseball_week_ranking(10543, 5, 2025)
    assert season["ref"].to_list() == [r["$ref"] for r in payload(offline_espn[0])["rankings"]]
    assert week.select("season", "week", "ranking_id", "current", "team_ref").rows() == [
        (2025, 5, 10543, rank["current"], rank["team"]["$ref"]) for rank in payload(offline_espn[1])["ranks"]
    ]


def test_college_game_all_retains_each_table_from_one_request(offline_espn):  # noqa: F811
    game = 401675653
    combined = college.espn_college_baseball_game_all(game)
    assert len(offline_espn) == 1
    assert combined["Plays"].equals(college.espn_college_baseball_pbp(game))
    assert combined["Team"].equals(college.espn_college_baseball_team_box(game))
    assert combined["Player"].equals(college.espn_college_baseball_player_box(game))


def test_team_records_keep_the_profile_season_and_identifier(offline_espn):  # noqa: F811
    profile = college.espn_college_baseball_team_season_profile(199, 2025)
    records = college.espn_college_baseball_team_record_detail(199, 2025, 0)
    assert all("/seasons/2025/" in url and "/teams/199" in url for url in offline_espn)
    assert records.select("team_id", "season").unique().rows() == profile.select("id", "season").rows()
    assert records["record_summary"].unique().to_list() == [payload(offline_espn[-1])["summary"]]


@pytest.mark.parametrize("league", ["college_baseball", "college_softball"])
def test_regulation_game_lengths_match_the_two_recorded_final_innings(league):
    raw = _load(f"league_ports/{league}_game_plays")
    constants = get_college_baseball_constants(league)
    assert f"/leagues/{constants.league_slug}/" in raw["$ref"]
    assert len(raw["items"]) == raw["count"]
    assert max(play["period"]["number"] for play in raw["items"]) == constants.innings
