"""Offline tests for League One Volleyball, Major League Volleyball, the AUSL and World Aquatics.

``tests/test_league_feeds.py`` runs the shared contract over these families; here their frames are checked against each
other and against the sources' own totals, on trimmed real captures (``tests/fixtures/<stem>/README.md``).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from sportsdataverse import _league_feeds as lf
from sportsdataverse import _site_pages as sp
from sportsdataverse.aquatics import world_aquatics_parsers as aquatics
from sportsdataverse.aquatics import world_aquatics_runtime
from sportsdataverse.baseball.ausl import ausl_parsers as ausl
from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.volleyball import lovb_parsers as lovb
from sportsdataverse.volleyball import mlv_parsers as mlv
from sportsdataverse.volleyball import mlv_runtime

FIXTURES = Path(__file__).parent / "fixtures"


def _load(stem: str, name: str) -> dict[str, Any]:
    return json.loads((FIXTURES / stem / f"{name}.json").read_text(encoding="utf-8"))


def _birth_keys(value: Any) -> set[str]:
    if isinstance(value, list):
        return set().union(*map(_birth_keys, value)) if value else set()
    if isinstance(value, dict):
        return {k for k in value if "birth" in k.lower() or k.lower() == "dob"} | _birth_keys(list(value.values()))
    return set()


def _saved(stem: str) -> list[Any]:
    return [json.loads(p.read_text(encoding="utf-8")) for p in (FIXTURES / stem).rglob("*.json")]


# -- League One Volleyball ------------------------------------------------------------------------------------------


def test_lovb_the_set_scores_give_the_sets_won():
    played = lovb.parse_lovb_schedule(_load("lovb", "schedule")).filter(pl.col("is_over"))
    assert played.height > 5
    sets = range(1, 6)
    for side, other in (("home", "away"), ("away", "home")):
        won = pl.sum_horizontal((pl.col(f"{side}_set_{n}") > pl.col(f"{other}_set_{n}")).fill_null(False) for n in sets)
        assert played.select(won.alias("won"))["won"].to_list() == played[f"{side}_sets"].to_list()


def test_lovb_a_match_ahead_has_no_score():
    ahead = lovb.parse_lovb_schedule(_load("lovb", "schedule")).filter(~pl.col("is_over"))
    scores = [c for c in ahead.columns if "_set" in c]
    assert ahead.height > 50 and all(ahead[c].null_count() == ahead.height for c in scores)


def test_lovb_standings_are_two_tables_that_balance():
    df = lovb.parse_lovb_standings(_load("lovb", "standings"))
    assert df.height == df["team"].n_unique() == 10 and df["table"].unique().sort().to_list() == [1, 2]
    for won, lost in (("wins", "losses"), ("sets_won", "sets_lost"), ("points_won", "points_lost")):
        assert df[won].sum() == df[lost].sum() > 0
    assert (df["wins"] + df["losses"] == df["matches_played"]).all()
    assert (df["home_wins"] + df["away_wins"] + df["neutral_wins"] == df["wins"]).all()


def test_lovb_players_add_up_to_their_club():
    players = lovb.parse_lovb_player_match_stats(_load("lovb", "player_match_stats"))
    teams = lovb.parse_lovb_team_match_stats(_load("lovb", "team_match_stats"))
    whole = teams.filter(pl.col("scope") == "match-totals-main-match").sort("team")
    counts = ["points", "kills", "aces", "blocks", "digs"]
    added = players.group_by("team").agg(pl.col(counts).sum()).sort("team")
    assert whole.height == 2 and added.select(counts).cast(pl.Float64).equals(whole.select(counts))
    assert (players["points"] == players["kills"] + players["aces"] + players["blocks"]).all()
    assert sorted(whole["kills"]) == sorted(whole["opponent_kills"])


def test_lovb_a_rank_of_zero_is_no_rank():
    raw = _load("lovb", "team_match_stats")
    assert '"kills_ranking": 0' in json.dumps(raw)
    ranks = lovb.parse_lovb_team_match_stats(raw)["kills_rank"]
    assert ranks.null_count() > 0 and ranks.min() >= 1


# -- Major League Volleyball ----------------------------------------------------------------------------------------


def test_mlv_points_are_kills_aces_and_blocks():
    for name in ("player_stats", "team_stats", "team_match_stats", "player_match_stats"):
        df = getattr(mlv, f"parse_mlv_{name}")(_load("mlv", name))
        assert (df["points"] == df["kills"] + df["aces"] + df["blocks"]).all(), name
        assert (df["points"] == df["side_out_points"] + df["break_points"]).all(), name


def test_mlv_a_clubs_matches_add_up_to_its_season():
    matches = mlv.parse_mlv_team_match_stats(_load("mlv", "team_match_stats"))
    season = mlv.parse_mlv_team_stats(_load("mlv", "team_stats")).filter(pl.col("team_id") == 5)
    counts = ["sets_played", "sets_won", "points", "kills", "attack_attempts", "assists", "aces", "blocks", "digs"]
    assert matches["team_id"].unique().to_list() == [5] and matches.height == season["matches_played"][0]
    assert matches.select(pl.col(counts).sum()).row(0) == season.select(counts).row(0)
    assert matches["is_winner"].sum() == season["matches_won"][0]
    assert matches["opponent"].null_count() == 0


def test_mlv_standings_points_follow_the_set_scores():
    df = mlv.parse_mlv_standings(_load("mlv", "standings"))
    wins = df["wins_3_0"] + df["wins_3_1"] + df["wins_3_2"]
    assert (wins == df["wins"]).all() and df["wins"].sum() == df["losses"].sum()
    points = 3 * (df["wins_3_0"] + df["wins_3_1"]) + 2 * df["wins_3_2"] + df["losses_2_3"]
    assert (points == df["standings_points"]).all()


def test_mlv_the_grades_of_a_box_score_add_up():
    df = mlv.parse_mlv_player_match_stats(_load("mlv", "player_match_stats"))
    graded = pl.sum_horizontal(
        pl.col(f"attack_{g}") for g in ("error", "win", "minus", "plus", "half_point", "exclamation")
    )
    checks = df.select(
        attempts=graded == pl.col("attack_attempts"),
        errors=pl.col("attack_error") + pl.col("attack_half_point") == pl.col("attack_errors"),
        aces=pl.col("serve_win") == pl.col("aces"),
    )
    assert checks.select(pl.all().all()).row(0) == (True, True, True)
    assert df["team_id"].n_unique() == 2 and df["is_home"].n_unique() == 2


MLV_SCHEDULES = ["schedule", "cases/schedule_2025", "cases/schedule_2026_playoffs", "cases/schedule_2027"]
#: A title of 2025 with a slip: "Sand Diego Mojo at Vegas Thrill".
MLV_MISSPELLED = 372


def test_mlv_the_visitor_is_named_first_only_when_the_venue_is_away():
    raws = [_load("mlv", name) for name in MLV_SCHEDULES]
    assert {row["venue_type"] for raw in raws for row in raw["data"]} == {"home", "away", "neutral"}
    games = pl.concat([mlv.parse_mlv_schedule(raw) for raw in raws])
    titles = games.filter(pl.col("title").str.contains(" at ") & (pl.col("match_id") != MLV_MISSPELLED))
    assert titles.height > 20
    assert (titles["away_team"] + " at " + titles["home_team"] == titles["title"]).all()
    assert games.filter("is_neutral")["match_id"].to_list() == [636] and games["is_time_tba"].sum() >= 2


@pytest.mark.parametrize("name", MLV_SCHEDULES)
def test_mlv_every_club_of_the_schedule_has_its_plain_name(name):
    raw = _load("mlv", name)
    games = mlv.parse_mlv_schedule(raw)
    names = set(games["home_team"]) | set(games["away_team"])
    assert None not in names and not [n for n in names if any(c in n for c in "#.0123456789")]
    ids = pl.concat([games.select(id=f"{side}_team_id", name=f"{side}_team") for side in ("home", "away")]).unique()
    assert ids.height == ids["id"].n_unique() == ids["name"].n_unique()


def test_mlv_the_saved_schedules_have_the_gaps_the_parser_fills():
    named = [row["first_team_name"] for name in MLV_SCHEDULES for row in _load("mlv", name)["data"]]
    assert None in named and "#1 Omaha Supernovas" in named and "No. 1 Indy Ignite" in named


def test_mlv_a_club_the_answer_never_names_stays_null():
    raw = {"data": [{"id": 1, "first_team_id": 6, "first_team_name": None, "second_team_id": 4}]}
    assert mlv.parse_mlv_schedule(raw).select("home_team_id", "home_team").row(0) == (6, None)


def test_mlv_no_birth_date_is_kept_or_returned(monkeypatch):
    saved = _saved("mlv")
    assert len(saved) == 13 and not _birth_keys(saved) and '"age"' not in json.dumps(saved)
    asked = []

    def fake(url: str, params: Any = None, **kwargs: Any) -> Any:
        asked.append(kwargs)
        player = {"full_name": "A", "birth_date": "x", "age": 1}
        rows = [{"player": player, "player_roster": {"player": player, "weight": 1}}]
        return {"data": rows, "meta": {"last_page": 2}}

    monkeypatch.setattr(lf._rt, "_get", fake)
    got = mlv_runtime._get("https://mlvb.com/api/rosters/278/player-rosters")
    assert (
        got["data"]
        == [{"player": {"full_name": "A"}, "player_roster": {"player": {"full_name": "A"}, "weight": 1}}] * 2
    )
    assert [kwargs["cache_ttl"] for kwargs in asked] == [0, 0], "the response cache would keep the birth dates"


# -- AUSL -----------------------------------------------------------------------------------------------------------


def _ausl_regular_season() -> pl.DataFrame:
    games = ausl.parse_ausl_schedule(_load("ausl", "schedule")).filter(~pl.col("is_playoff"))
    sides = []
    for side, other in (("home", "away"), ("away", "home")):
        sides.append(
            games.select(
                team=f"{side}_team",
                wins=(pl.col(f"{side}_score") > pl.col(f"{other}_score")).cast(pl.Int64),
                runs_scored=f"{side}_score",
                runs_allowed=f"{other}_score",
            )
        )
    return pl.concat(sides).group_by("team").agg(pl.all().sum()).sort("team")


def test_ausl_the_schedule_adds_up_to_the_standings():
    table = ausl.parse_ausl_standings(_load("ausl", "standings")).sort("team")
    assert table.height == 6 and table["wins"].sum() == table["losses"].sum() == 75
    assert _ausl_regular_season().equals(table.select("team", "wins", "runs_scored", "runs_allowed"))


def test_ausl_a_result_that_names_a_wrong_club_keeps_its_scores_on_the_right_side():
    games = ausl.parse_ausl_schedule(_load("ausl", "schedule"))
    # the site prints "Spark 7, Blaze 2" for a game between the Spark and the Volts
    row = games.filter(pl.col("result") == "Spark 7, Blaze 2").row(0, named=True)
    assert (row["away_team"], row["away_score"], row["home_team"], row["home_score"]) == ("Spark", 7, "Volts", 2)


def test_ausl_pitching_agrees_with_fielding_and_era_is_over_seven_innings():
    pitching = ausl.parse_ausl_team_pitching(_load("ausl", "team_pitching"))
    fielding = ausl.parse_ausl_team_fielding(_load("ausl", "team_fielding"))
    assert pitching["outs_recorded"].to_list() == fielding["putouts"].to_list()
    era = (pitching["earned_runs"] * 21 / pitching["outs_recorded"]).round(2)
    assert (era - pitching["earned_run_average"]).abs().max() < 0.011


def test_ausl_the_second_2b_heading_is_stolen_bases():
    raw = {"tables": [{"columns": ["Athlete", "2B", "3B", "2B"], "rows": [{"cells": ["Doe, J", "4", "1", "9"]}]}]}
    assert ausl.parse_ausl_player_batting(raw).select("doubles", "stolen_bases").row(0) == (4, 9)


@pytest.mark.parametrize("name", ["player_pitching", "player_fielding"])
def test_ausl_a_player_of_more_than_one_club_has_none(name):
    raw = _load("ausl", name)
    dashes = sum("\u2013" in row["cells"][:1] for grid in raw["tables"] for row in grid["rows"])
    teams = getattr(ausl, f"parse_ausl_{name}")(raw)["team"]
    assert teams.null_count() == dashes > 0 and all(team.isalpha() for team in teams.drop_nulls())


# -- World Aquatics -------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "name, final", [("results_duet", "Free Routine - Final"), ("results_team", "Free Routine")], ids=["duet", "team"]
)
def test_world_aquatics_the_total_of_the_routines_is_in_the_summary(name, final):
    df = aquatics.parse_world_aquatics_results(_load("world_aquatics", f"cases/{name}"))
    routine = {row["country_code"]: row for row in df.iter_rows(named=True) if row["heat"] == final}
    technical = {row["country_code"]: row for row in df.iter_rows(named=True) if row["heat"] == "Technical Routine"}
    total = df.filter(pl.col("heat") == "Finals Summary")
    assert total["is_summary"].all() and total["medal"].to_list()[:2] == ["G", "S"]
    for row in total.iter_rows(named=True):
        country = row["country_code"]
        assert row["points"] == pytest.approx(routine[country]["points"] + technical[country]["points"], abs=1e-4)
        assert row["members"] == routine[country]["members"] and len(row["members"]) in (2, 8)
    assert df.filter(~pl.col("is_summary"))["medal"].null_count() == df.filter(~pl.col("is_summary")).height


def test_world_aquatics_a_swimming_summary_is_left_out():
    raw = _load("world_aquatics", "cases/splits_neutral_relay")
    assert [heat["Name"] for heat in raw["Heats"] if heat["IsSummary"]] == ["Heats Summary"]
    for parse in (aquatics.parse_world_aquatics_results, aquatics.parse_world_aquatics_splits):
        assert "Heats Summary" not in parse(raw)["heat"].to_list()


def test_world_aquatics_a_relay_leg_keeps_the_relays_country():
    raw = _load("world_aquatics", "cases/splits_neutral_relay")
    # the swimmers of "ROC" are filed under "RUS"
    assert "RUS" in json.dumps(raw)
    splits, results = aquatics.parse_world_aquatics_splits(raw), aquatics.parse_world_aquatics_results(raw)
    assert set(splits["country_code"]) == set(results["country_code"]) == {"ROC", "USA"}


def test_world_aquatics_a_new_record_stands_beside_the_one_it_beats():
    df = aquatics.parse_world_aquatics_swimming_records(_load("world_aquatics", "cases/swimming_records_new"))
    new, old = (df.filter(pl.col("record_status") == status).sort("event") for status in (1, 2))
    assert new.height == old.height == 3 and new["event"].to_list() == old["event"].to_list()
    assert (new["seconds"] < old["seconds"]).all() and (new["record_date"] > old["record_date"]).all()


def test_world_aquatics_relay_splits_end_at_the_final_time():
    raw = _load("world_aquatics", "splits")
    splits = aquatics.parse_world_aquatics_splits(raw).sort("split")
    keys = ["heat", "country_code"]
    ends = splits.group_by(keys, maintain_order=True).agg(
        pl.col("seconds").last().alias("end"),
        pl.col("split_seconds").sum().alias("added"),
        pl.col("distance").last(),
        pl.col("leg").n_unique(),
    )
    results = aquatics.parse_world_aquatics_results(raw).join(ends, on=keys)
    assert results.height == ends.height > 5
    assert set(ends["distance"]) == {400} and set(ends["leg"]) == {4}
    for total in ("end", "added"):
        assert (results["seconds"] - results[total]).abs().max() < 0.011
    assert results["members"].list.len().unique().to_list() == [4]


def test_world_aquatics_dives_add_up_to_the_total():
    raw = _load("world_aquatics", "dives")
    dives = aquatics.parse_world_aquatics_dives(raw)
    added = dives.group_by("heat", "person_id").agg(pl.col("points").sum().round(2).alias("sum"))
    results = aquatics.parse_world_aquatics_results(raw).join(added, on=["heat", "person_id"])
    assert results.height == added.height > 5 and (results["points"] - results["sum"]).abs().max() < 0.011
    assert '"=' in json.dumps(raw), "the capture has a tie, printed as =2"
    assert dives["rank"].null_count() == 0


def test_world_aquatics_quarters_and_shootout_add_up_to_the_score():
    df = aquatics.parse_world_aquatics_water_polo_matches(_load("world_aquatics", "water_polo_matches"))
    for side in ("home", "away"):
        parts = [f"{side}_quarter_{n}" for n in range(1, 5)] + [f"{side}_shootout"]
        assert (df.select(sum=pl.sum_horizontal(parts))["sum"] == df[f"{side}_score"]).all()
    assert df["home_shootout"].drop_nulls().len() == 2


def test_world_aquatics_the_medal_table_counts_the_medalists():
    raw = _load("world_aquatics", "medalists")
    table = aquatics.parse_world_aquatics_medals(raw).filter(~pl.col("is_total"))
    medalists = aquatics.parse_world_aquatics_medalists(raw)
    assert medalists.height == table["total"].sum() > 0


def test_world_aquatics_races_and_matches_add_up_to_the_ranking_points():
    races = aquatics.parse_world_aquatics_open_water_rankings(_load("world_aquatics", "open_water_rankings"))
    swimmers = races.group_by("rank", "person_id", "total_points").agg(pl.col("race_points").sum())
    assert swimmers.height > 5 and (swimmers["race_points"] - swimmers["total_points"]).abs().max() < 1e-6
    matches = aquatics.parse_world_aquatics_water_polo_rankings(_load("world_aquatics", "water_polo_rankings"))
    teams = matches.group_by("country_code", "total_points").agg(pl.col("match_points").sum())
    assert teams.height == 4 and (teams["match_points"] - teams["total_points"]).abs().max() < 1e-6


def test_world_aquatics_no_birth_date_is_kept_or_returned(monkeypatch):
    saved = _saved("world_aquatics")
    assert len(saved) == 20 and not _birth_keys(saved)
    # every spelling the site uses: a swimmer's, a relay's and, in water polo, a player's
    result = {
        "FullName": "A",
        "DOB": "x",
        "SubResults": [{"dateOfBirth": "x", "yearOfBirth": 1}],
        "TeamMembers": [{"FullName": "B", "DateOfBirth": "x"}],
    }
    answer = {"Results": [result]}
    asked = {}

    def fake(url: str, params: Any = None, **kwargs: Any) -> Any:
        asked.update(kwargs)
        return answer

    monkeypatch.setattr(lf._rt, "_get", fake)
    got = world_aquatics_runtime._get("https://api.worldaquatics.com/fina/events/e-1")
    assert got["Results"] == [{"FullName": "A", "SubResults": [{}], "TeamMembers": [{"FullName": "B"}]}]
    assert asked["cache_ttl"] == 0, "the response cache would keep the birth dates"


@pytest.mark.parametrize(
    "path, error", [("rankings/waterPolo", AssetFetchError), ("events/00000000", NoDataError)], ids=["ranking", "event"]
)
def test_world_aquatics_a_ranking_that_does_not_answer_is_a_failed_fetch(monkeypatch, path, error):
    def missing(url: str, params: Any = None, **kwargs: Any) -> Any:
        raise NoDataError(url)

    monkeypatch.setattr(lf._rt, "_get", missing)
    with pytest.raises(error):
        world_aquatics_runtime._get(f"https://api.worldaquatics.com/fina/{path}")


# -- page data with back references ---------------------------------------------------------------------------------


def _stream(*rows: str) -> str:
    return "".join(f"<script>self.__next_f.push([1,{json.dumps(row)}])</script>" for row in rows)


def test_flight_follows_the_streams_references():
    page = _stream(
        '1:["$","div",null,{"stats":[{"team":{"slug":"a"},"n":1},{"team":"$1:3:stats:0:team","n":"$undefined"}]}]\n',
        '2:["$","p",null,{"stats":[{"team":"$1:props:stats:0:team"}]}]\n',
    )
    assert sp.flight("stats")(page) == {"stats": [{"team": {"slug": "a"}, "n": 1}, {"team": {"slug": "a"}, "n": None}]}
    assert [b["stats"][0]["team"] for b in sp.flights("stats")(page)["blocks"]] == [{"slug": "a"}] * 2


def test_flight_a_reference_that_leads_nowhere_is_a_page_without_its_data():
    page = _stream('1:["$","div",null,{"stats":"$1:props:gone:0"}]\n')
    assert sp.flight("stats")(page) is None and sp.flights("stats")(page) is None


@pytest.mark.parametrize("status", [204, 205])
def test_empty_ranking_is_not_a_failed_ranking(monkeypatch, status):
    from tests.codegen.test_runtime_errors import _serve

    _serve(monkeypatch, status)
    assert world_aquatics_runtime._get("https://api.worldaquatics.com/fina/rankings/waterPolo") == {}


@pytest.mark.parametrize(
    ("runtime", "family", "name", "rows", "path"),
    [
        (world_aquatics_runtime, "world_aquatics", "results", "Heats.0.Results", "/events/1"),
        (mlv_runtime, "mlv", "roster", "data.0.player", "/rosters/278/player-rosters"),
    ],
)
def test_private_fields_do_not_change_captured_results(monkeypatch, runtime, family, name, rows, path):
    raw = _load(family, name)
    raw.pop("_request")
    expected = json.loads(json.dumps(raw))
    nested = raw
    for key in rows.split("."):
        nested = nested[int(key)] if key.isdigit() else nested[key]
    record = nested[0] if isinstance(nested, list) else nested
    record.update({"DOB": None, "dateOfBirth": None})
    if family == "mlv":
        record["Age"] = None
    monkeypatch.setattr(lf._rt, "_get", lambda *args, **kwargs: raw)
    result = runtime._get(runtime.HOST + path)
    result.pop("_request")
    assert result == expected


def test_mlv_paginated_roster_requires_first_page_rows(monkeypatch):
    raw = _load("mlv", "roster")
    raw.pop("data")
    raw["meta"] = {"last_page": 2}
    monkeypatch.setattr(lf._rt, "_get", lambda *args, **kwargs: raw)
    with pytest.raises(AssetFetchError, match="page 1"):
        mlv_runtime._get("https://mlvb.com/api/rosters/278/player-rosters")


@pytest.mark.parametrize("name", ["splits", "cases/splits_neutral_relay"])
def test_world_aquatics_seconds_follow_each_recorded_clock(name):
    raw = _load("world_aquatics", name)
    splits = aquatics.parse_world_aquatics_splits(raw)
    cumulative = pl.col("split_seconds").cum_sum().over("heat", "country_code", order_by="split")
    assert splits.select(cumulative).to_series().to_list() == pytest.approx(splits["seconds"].to_list())
    for frame in (aquatics.parse_world_aquatics_results(raw), splits):
        for clock, seconds in frame.select("time", "seconds").iter_rows():
            minutes, _, remainder = clock.rpartition(":")
            assert seconds == pytest.approx(int(minutes or 0) * 60 + float(remainder))


def test_world_aquatics_untimed_results_have_no_duration():
    rows = aquatics.parse_world_aquatics_results(_load("world_aquatics", "cases/results_duet"))
    assert rows.height == 15
    assert rows["seconds"].null_count() == rows["time"].null_count() == rows.height


@pytest.mark.parametrize("broken", ["$1:props:gone", "$1:props:rows:999", "$1:props:rows:-1", "$2:props:rows"])
def test_flight_bad_path_does_not_erase_unrelated_teams(broken, caplog):
    teams = _load("unrivaled", "team_stats")["rows"]

    def block(n, rows):
        return f"{n}:" + json.dumps(["$", "div", None, {"rows": rows}]) + "\n"

    page = _stream(block(1, teams), block(2, broken), block(3, ["$1:props:rows:0"]))
    found = sp.flights("rows")(page)
    assert [r["id"] for b in found["blocks"] for r in b["rows"]] == [r["id"] for r in [*teams, teams[0]]]
    assert "block 2" in caplog.text
    assert sp.flight("rows")(_stream(block(2, broken), block(1, teams))) == {"rows": teams}


def test_flight_reference_depth_is_bounded():
    teams = _load("unrivaled", "team_stats")["rows"]
    rows = {str(i): f"${i + 1}" for i in range(1, 7)}
    rows["7"] = teams
    assert sp._follow("$2", rows) == teams
    with pytest.raises(ValueError, match="excessive nesting"):
        sp._follow("$1", rows)
