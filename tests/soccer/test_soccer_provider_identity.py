"""Reconcile soccer tables against provider records, before joining them."""

import csv
import io
import json
from pathlib import Path

import polars as pl

from sportsdataverse.soccer.asa_parsers import parse_asa_goals_added
from sportsdataverse.soccer.fifa_parsers import parse_fifa
from sportsdataverse.soccer.football_data_parsers import parse_football_data
from sportsdataverse.soccer.fotmob_parsers import parse_fotmob
from sportsdataverse.soccer.openligadb_parsers import parse_openligadb
from sportsdataverse.soccer.uefa_parsers import parse_uefa
from sportsdataverse.soccer.mls.mls_api_parsers import parse_mls_match_events
from sportsdataverse.soccer.nwsl.nwsl_api_parsers import parse_nwsl_stats
from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

FIXTURES = Path(__file__).parents[1] / "fixtures"


def capture(name):
    return json.loads((FIXTURES / (name + ".json")).read_bytes())


def test_each_action_retains_its_parent_player_clubs_and_minutes():
    players = capture("asa/players_goals-added")
    frames = parse_asa_goals_added(players)
    expected = [
        (
            p["player_id"],
            ",".join(p["team_id"]) if isinstance(p["team_id"], list) else p["team_id"],
            p["minutes_played"],
        )
        for p in players
    ]
    cols = ["player_id", "team_id", "minutes_played"]
    assert frames["summary"].select(cols).rows() == expected
    assert frames["actions"].select(cols).rows() == [
        keys for keys, player in zip(expected, players) for _ in player["data"]
    ]


def test_fifa_results_retain_only_matches_when_metadata_leaks_into_array():
    page = capture("fifa/calendar__matches")
    matches = page["Results"]
    # Replay the provider's own continuation token between intact records.
    mixed = [matches[0], page["ContinuationToken"], *matches[1:]]
    ids = parse_fifa({**page, "Results": mixed})["id_match"]
    assert ids.to_list() == [str(m["IdMatch"]) for m in matches]


def test_football_data_scores_match_csv_in_both_backends():
    text = (FIXTURES / "football_data/league_season.csv").read_text(encoding="utf-8-sig")
    games = list(csv.DictReader(io.StringIO(text)))
    expected = [(g["HomeTeam"], g["AwayTeam"], int(g["FTHG"]), int(g["FTAG"])) for g in games]
    cols = ["home_team", "away_team", "fthg", "ftag"]
    assert parse_football_data(text).select(cols).rows() == expected
    pdf = parse_football_data(text.encode(), return_as_pandas=True)
    assert list(pdf[cols].itertuples(index=False, name=None)) == expected


def test_fotmob_match_arrays_stay_with_their_leagues():
    page = capture("fotmob/matches")
    leagues = parse_fotmob(page)
    assert leagues.schema["id"] == pl.String
    assert [(key, json.loads(matches)) for key, matches in leagues.select("id", "matches").rows()] == [
        (str(row["id"]), row["matches"]) for row in page["leagues"]
    ]


def test_openligadb_match_scores_stay_with_their_sides():
    games = capture("openligadb/getmatchdata__league__season")
    rows = parse_openligadb(games).select("match_id", "team1_team_id", "team2_team_id", "match_results")
    assert [(key, a, b, json.loads(scores)) for key, a, b, scores in rows.rows()] == [
        (str(g["matchID"]), str(g["team1"]["teamId"]), str(g["team2"]["teamId"]), g["matchResults"]) for g in games
    ]


def test_last_five_retains_team_and_game_order():
    raw = capture("espn/soccer/eng.1/site-v2/summary")
    expected = [(int(r["team"]["id"]), int(e["id"]), e.get("score")) for r in raw["lastFiveGames"] for e in r["events"]]
    assert expected
    recent = parse_soccer_summary(raw)["last_five"]
    assert recent.select("team_id", "event_id", "score").rows() == expected


def test_uefa_map_and_list_agree_on_match_identity():
    matches = capture("uefa/match__v5__matches")
    keyed = {r["id"]: {k: v for k, v in r.items() if k != "id"} for r in matches}
    cols = ["id", "home_team_id", "away_team_id"]
    expected = [(m["id"], m["homeTeam"]["id"], m["awayTeam"]["id"]) for m in matches]
    for source in [matches, keyed]:
        assert parse_uefa(source).select(cols).rows() == expected


def test_mls_chronology_uses_provider_time_instead_of_event_number():
    page = capture("mls_api/match_events")
    records = sorted([row["event"] for row in page["events"]], key=lambda e: e["event_time"])
    ids = [str(e["event_id"]) for e in records]
    assert ids != sorted(ids)
    assert parse_mls_match_events(page)["events"]["event_id"].to_list() == ids


def test_nwsl_stat_keys_stay_with_the_player():
    page = capture("nwsl_api/sdp_stats_players")
    assert parse_nwsl_stats(page).select("player_id", "stats_id", "stats_value").rows() == [
        (player["playerId"], stat["statsId"], str(stat["statsValue"]))
        for player in page["players"]
        for stat in player["stats"]
    ]


def test_backends_preserve_text_identifiers_on_real_provider_rows():
    for parser, name, key in [
        (parse_fotmob, "fotmob/matches", "id"),
        (parse_uefa, "uefa/match__v5__matches", "away_team_id"),
        (parse_asa_goals_added, "asa/players_goals-added", "team_id"),
    ]:
        raw = capture(name)
        frames = [parser(raw, return_as_pandas=flag) for flag in [False, True]]
        left, right = [f["actions"] if isinstance(f, dict) else f for f in frames]
        assert left.schema[key] == pl.String
        assert left[key].to_list() == right[key].to_list()
