"""Provider identities and result boundaries checked against archived responses."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl

from sportsdataverse.providers.cbs.cbs_napi_parsers import parse_cbs_napi_standings
from sportsdataverse.providers.espn_content.espn_content_parsers import parse_espn_content
from sportsdataverse.providers.fox.fox_api_parsers import parse_fox_api_nav
from sportsdataverse.providers.ncaa_gql import ncaa_gql_runtime
from sportsdataverse.providers.ncaa_gql.ncaa_gql_parsers import parse_ncaa_gql_pbp, parse_ncaa_gql_team_stats
from sportsdataverse.providers.yahoo.yahoo_shangrila_parsers import parse_yahoo_shangrila
from sportsdataverse.providers.yahoo.yahoo_tennis_parsers import parse_yahoo_tennis_matches

FIXTURES = Path(__file__).parent / "fixtures"


def _read(path):
    return json.loads((FIXTURES / f"{path}.json").read_text(encoding="utf8"))


def test_story_and_news_preserve_the_same_article_key_and_headline():
    story = _read("espn_content/story")
    article = story["headlines"][0]
    assert article["id"] == 49778940
    for raw in (story, article, _read("espn_content/news")):
        out = parse_espn_content(raw).filter(id=article["id"])
        assert out.select("now_id", "headline").rows() == [(article["nowId"], article["headline"])]
    assert parse_espn_content({**story, "headlines": None}).is_empty()


def test_ncaa_volleyball_set_scores_do_not_carry_between_sets():
    raw = _read("ncaa_gql/pbp")
    game = raw["data"]["playbyplay"]
    plays = parse_ncaa_gql_pbp(raw)
    assert plays["period"].unique().sort().to_list() == [1, 2, 3]
    assert plays.select("period", "home_score", "away_score").rows() == [
        (int(period["periodNumber"]), play["homeScore"], play["visitorScore"])
        for period in game["periods"]
        for block in period["playbyplayStats"]
        for play in block["plays"]
    ]
    raw = _read("ncaa_gql/team_stats")
    stats = parse_ncaa_gql_team_stats(raw)
    assert stats["contest_id"].unique().to_list() == plays["contest_id"].unique().to_list() == [6645228]
    assert stats.filter(stat="points").select("team_id", "value").rows() == [
        (team["teamId"], team["teamStats"]["points"]) for team in raw["data"]["boxscore"]["teamBoxscore"]
    ]


def test_ncaa_volleyball_stored_queries_keep_identical_variables_and_distinct_operations():
    hashes = []
    for key in ("boxscore", "team_stats"):
        args = _read(f"ncaa_gql/{key}")["_request"]
        query = ncaa_gql_runtime._build_query({"operation": key, **args})
        assert json.loads(query["variables"]) == {"contestId": "6645228", "staticTestEnv": None}
        hashes.append(json.loads(query["extensions"])["persistedQuery"]["sha256Hash"])
    assert hashes[0] != hashes[1]


def test_tennis_sets_keep_match_and_side_keys_without_inferring_missing_scores():
    raw = _read("yahoo_shangrila/tennis/tournaments_by_date_20260701")
    matches = [
        match
        for tournament in raw["data"]["tennisTournaments"]
        for event in tournament["events"]
        for match in event["matches"]
    ]
    out = parse_yahoo_tennis_matches(raw)
    for match in matches:
        row = out.filter(match_id=match["matchId"]).row(0, named=True)
        for side in (1, 2):
            assert row[f"player_{side}_id"] == match[f"side{side}Players"][0]["playerId"]
            for score in match["setScores"]:
                assert row[f"player_{side}_set_{score['setNumber']}"] == score[f"side{side}Score"]
    match = next(m for m in matches if m["matchId"] == "ten.g.15753055")
    match["setScores"][0].pop("side1Score")
    row = parse_yahoo_tennis_matches(raw).filter(match_id=match["matchId"]).row(0, named=True)
    assert row["player_1_sets_won"] is row["player_2_sets_won"] is None
    assert row["player_1_set_1"] is None and row["player_2_set_1"] == 6


def test_yahoo_driver_race_and_season_rows_retain_their_own_keys():
    races = _read("yahoo_shangrila/driver_results")
    seasons = _read("yahoo_shangrila/driver_splits")
    assert parse_yahoo_shangrila(races).select("race_id", "place", "points").rows() == [
        (r["raceId"], r["place"], r["points"]) for r in races["data"]["players"][0]["driverRaceResults"]
    ]
    splits = parse_yahoo_shangrila(seasons)
    assert [(year, json.loads(stats)) for year, stats in splits.select("season", "stats").rows()] == [
        (s["season"], s["stats"]) for s in seasons["data"]["players"][0]["driverSeasonStats"]
    ]


def test_fox_conference_ids_follow_the_content_uri():
    raw = _read("fox_api/cbk_league_conferences")
    rows = parse_fox_api_nav(raw)
    assert rows.schema["fox_id"] == pl.String
    assert rows.select("fox_id", "content_uri").rows() == [
        (uri.rsplit("/", 1)[-1], uri)
        for group in raw["groups"]
        for item in group["items"]
        for uri in [item["entityLink"]["contentUri"]]
    ]


def test_cbs_nhl_standings_keep_conference_rank_with_its_season_type():
    raw = _read("cbs/team_standings_nhl")
    standings = parse_cbs_napi_standings(raw)
    assert standings.select(
        "season_year", "season_type", "wins_number", "hockey_nhl_conference_ranking_ranking"
    ).rows() == [
        (int(year), phase, data["wins"]["number"], data["hockey-nhl-conference-ranking"]["ranking"])
        for year, phases in raw.items()
        for phase, data in phases.items()
    ]
