"""Offline tests for MyFantasyLeague, Fleaflicker, OpenF1, Sumo-API and the UFA stats API.

``tests/test_league_feeds.py`` runs the shared contract over these families; here their frames are checked against each
other and against the sources' own totals, on trimmed real captures (``tests/fixtures/<stem>/README.md``).
"""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
from typing import Any

import polars as pl
import pytest

import sportsdataverse
from sportsdataverse import _league_feeds as lf
from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.f1 import openf1_parsers as openf1
from sportsdataverse.providers.fleaflicker import fleaflicker_parsers as flea
from sportsdataverse.providers.myfantasyleague import mfl_parsers as mfl
from sportsdataverse.providers.myfantasyleague import mfl_runtime
from sportsdataverse.sumo import sumo_parsers as sumo
from sportsdataverse.sumo import sumo_runtime
from sportsdataverse.ultimate import ufa_parsers as ufa

FIXTURES = Path(__file__).parent / "fixtures"


def _load(stem: str, name: str) -> dict[str, Any]:
    return json.loads((FIXTURES / stem / f"{name}.json").read_text(encoding="utf-8"))


# -- MyFantasyLeague ------------------------------------------------------------------------------------------------


def test_mfl_three_requests_agree_on_the_week():
    results = mfl.parse_mfl_weekly_results(_load("mfl", "weekly_results"))
    keys = ["franchise_id", "opponent_id", "is_home", "score"]
    schedule = mfl.parse_mfl_schedule(_load("mfl", "schedule")).select(*keys, "result")
    live = mfl.parse_mfl_live_scoring(_load("mfl", "live_scoring")).select(keys)
    assert results.height == 4
    assert results.join(schedule, on=[*keys, "result"]).height == results.height
    assert results.join(live, on=keys).height == results.height


def test_mfl_a_franchise_matched_with_itself_is_one_row_without_an_opponent():
    raw = _load("mfl", "weekly_results_week14")
    asked = [side["id"] for matchup in raw["weeklyResults"]["matchup"] for side in matchup["franchise"]]
    results = mfl.parse_mfl_weekly_results(raw)
    assert len(asked) == 4 and results["franchise_id"].to_list() == asked[::2]
    assert results["opponent_id"].null_count() == results["result"].null_count() == results.height
    assert results["regular_season"].all() and results["score"].null_count() == 0
    players = mfl.parse_mfl_weekly_players(raw)
    assert players.height == players.unique(["franchise_id", "player_id"]).height == 6


@pytest.mark.parametrize("name", ["weekly_results", "live_scoring"])
def test_mfl_a_franchise_outside_the_matchups_keeps_its_row(name):
    rows = getattr(mfl, f"parse_mfl_{name}")(_load("mfl", f"{name}_week16"))
    assert rows.height == rows["franchise_id"].n_unique() == 6
    assert rows["week"].to_list() == [16] * 6
    assert rows["opponent_id"].is_null().to_list() == [False] * 4 + [True] * 2


def test_mfl_a_franchise_with_two_games_in_a_week_lists_its_players_once():
    raw = _load("mfl", "weekly_results_two_games")
    results = mfl.parse_mfl_weekly_results(raw)
    twice = results.group_by("franchise_id").agg(pl.col("opponent_id").n_unique()).sort("opponent_id")
    assert results.height == 4 and twice["opponent_id"].to_list() == [1, 1, 2]
    players = mfl.parse_mfl_weekly_players(raw)
    assert players.height == players.unique(["franchise_id", "player_id"]).height == 9


def test_mfl_starters_add_up_to_the_score():
    results = mfl.parse_mfl_weekly_results(_load("mfl", "weekly_results"))
    players = mfl.parse_mfl_weekly_players(_load("mfl", "weekly_players"))
    started = players.filter(pl.col("status") == "starter")
    total = started.group_by("franchise_id").agg(pl.col("score").sum().round(2).alias("sum"), pl.col("player_id"))
    both = results.join(total, on="franchise_id")
    assert both.height == results.height and (both["score"] == both["sum"]).all()
    assert all(set(a) == set(b) for a, b in zip(both["starters"], both["player_id"]))


def test_mfl_ids_keep_their_leading_zeros():
    assert "0531" in mfl.parse_mfl_players(_load("mfl", "players"))["player_id"].to_list()
    assert mfl.parse_mfl_franchises(_load("mfl", "franchises"))["franchise_id"][0] == "0001"


def test_mfl_standings_read_whichever_columns_the_league_shows():
    record_only = mfl.parse_mfl_standings(_load("mfl", "standings")).row(0, named=True)
    assert (record_only["wins"], record_only["losses"], record_only["ties"]) == (10, 3, 0)
    assert record_only["victory_points"] is None and record_only["blind_bid_balance"] == 81.0
    other = mfl.parse_mfl_standings(_load("mfl", "standings_other_columns")).row(0, named=True)
    assert (other["wins"], other["losses"], other["streak"], other["victory_points"]) == (25, 1, "W15", 50.0)
    assert other["points_against"] is None


def test_mfl_transactions_split_the_text_by_kind():
    moves = mfl.parse_mfl_transactions(_load("mfl", "transactions"))
    first = {kind: moves.filter(pl.col("type") == kind).row(0, named=True) for kind in moves["type"].unique()}
    assert (first["FREE_AGENT"]["added"], first["FREE_AGENT"]["dropped"]) == (["13794"], ["14095"])
    bid = first["BBID_WAIVER"]
    assert (bid["added"], bid["bid"], bid["dropped"]) == (["12213"], 0.0, ["13194"])
    trade = first["TRADE"]
    assert (trade["franchise_id"], trade["trade_partner_id"]) == ("0002", "0006")
    assert (trade["gave_up"], trade["received"]) == (["14113"], ["13157", "FP_0006_2021_4"])
    assert trade["added"] is None and first["IR"]["deactivated"] == ["12658"]
    assert (first["TAXI"]["promoted"], first["TAXI"]["demoted"]) == (["13919"], ["14936"])


def test_mfl_an_auction_adds_a_player_only_when_it_is_won():
    moves = mfl.parse_mfl_transactions(_load("mfl", "transactions_auction"))
    assert moves["bid"].null_count() == moves["bid_player_id"].null_count() == 0
    assert moves["dropped"].null_count() == moves.height
    won = moves.filter(pl.col("type") == "AUCTION_WON")
    assert won.height == 3 and won["added"].list.first().to_list() == won["bid_player_id"].to_list()
    assert moves.filter(pl.col("type") != "AUCTION_WON")["added"].null_count() == 6


def test_mfl_playoff_winner_plays_on():
    games = mfl.parse_mfl_playoff_bracket(_load("mfl", "playoff_bracket"))
    won = {
        g["game_id"]: g["home_franchise_id"] if g["home_points"] > g["away_points"] else g["away_franchise_id"]
        for g in games.iter_rows(named=True)
    }
    later = games.filter(pl.col("home_winner_of_game").is_not_null())
    assert later.height == 3
    for g in later.iter_rows(named=True):
        assert g["home_franchise_id"] == won[g["home_winner_of_game"]]
        assert g["away_franchise_id"] == won[g["away_winner_of_game"]]


def test_mfl_a_list_of_one_is_the_object_itself():
    raw = {"rosters": {"franchise": {"id": "0001", "week": "3", "player": {"id": "0531", "status": "ROSTER"}}}}
    assert mfl.parse_mfl_rosters(raw).select("franchise_id", "player_id", "week").rows() == [("0001", "0531", 3)]


@pytest.mark.parametrize(
    "text, error",
    [
        ("Invalid league ID 99999", NoDataError),
        ("Auction has not been setup yet.", NoDataError),
        ("API requires logged in user in league ID 1 - Please be sure to pass the proper cookie", AssetFetchError),
    ],
)
def test_mfl_an_error_with_http_200_is_raised(monkeypatch, text, error):
    monkeypatch.setattr(mfl_runtime.FEED, "get", lambda *a, **k: {"error": {"$t": text}, "_request": {}})
    with pytest.raises(error, match=text[:20]):
        mfl_runtime._get("https://api.myfantasyleague.com/2026/export", {"TYPE": "rosters"})


def test_mfl_does_not_ask_again_after_a_429():
    assert 429 not in mfl_runtime.FEED.retry and 429 in lf.LeagueFeed().retry
    assert mfl_runtime.FEED.min_interval >= 1.0


# -- Fleaflicker ----------------------------------------------------------------------------------------------------


def test_fleaflicker_starters_add_up_to_the_scoreboard():
    box = flea.parse_fleaflicker_boxscore(_load("fleaflicker", "boxscore"))
    game = flea.parse_fleaflicker_scoreboard(_load("fleaflicker", "scoreboard")).filter(pl.col("game_id") == 47213790)
    started = box.filter(pl.col("group") == "START").group_by("side").agg(pl.col("points").sum().round(2))
    assert dict(started.iter_rows()) == {"home": game["home_score"][0], "away": game["away_score"][0]}


def test_fleaflicker_a_value_left_out_is_zero_and_a_dash_is_null():
    number = flea._number("n")
    assert number({"n": {"formatted": "0"}}) == 0 and number({"n": {"formatted": ".000"}}) == 0
    assert number({"n": {"formatted": "\u2014"}}) is None and number({}) is None
    assert number({"n": {"value": 25.579998, "formatted": "25.58"}}) == 25.58


def test_fleaflicker_category_points_add_up_to_the_total():
    df = flea.parse_fleaflicker_category_standings(_load("fleaflicker", "category_standings"))
    by = df.group_by("team_id", "total_points").agg(pl.col("category_points").sum().alias("sum"))
    assert by.height == 16 and (by["total_points"] == by["sum"]).all()
    points_league = _load("fleaflicker", "standings")
    assert flea.parse_fleaflicker_category_standings(points_league).height == 0


def test_fleaflicker_standings_games_and_order():
    df = flea.parse_fleaflicker_standings(_load("fleaflicker", "standings"))
    assert df.select((pl.col("wins") + pl.col("losses") + pl.col("ties")).n_unique()).item() == 1
    assert sorted(df["rank"]) == list(range(1, 17))
    assert (df["division_wins"] <= df["wins"]).all()


def test_fleaflicker_defaults_left_out_of_the_answer_are_filled():
    moves = flea.parse_fleaflicker_transactions(_load("fleaflicker", "transactions"))
    assert {"ADD", "DROP", "CLAIM"} == set(moves["type"])
    slots = flea.parse_fleaflicker_roster_positions(_load("fleaflicker", "roster_positions"))
    assert slots.filter(pl.col("slot") == "BN").select("group", "starters").rows() == [("BENCH", 0)]
    assert slots.filter(pl.col("group") == "START")["starters"].sum() == _load("fleaflicker", "rules")["numStarters"]


def test_fleaflicker_a_pick_in_a_trade_has_no_player():
    trades = flea.parse_fleaflicker_trades(_load("fleaflicker", "trades"))
    picks = trades.filter(pl.col("asset") == "pick")
    assert (
        picks.height > 0 and picks["player_id"].null_count() == picks.height and picks["pick_round"].null_count() == 0
    )
    assert trades.filter(pl.col("asset") == "player")["player_id"].null_count() == 0


def test_fleaflicker_trades_keep_the_players_let_go():
    trades = flea.parse_fleaflicker_trades(_load("fleaflicker", "trades"))
    released = trades.filter(pl.col("asset") == "released")
    assert released["player_id"].to_list() == [14660, 13665, 8432, 15580]


def test_fleaflicker_players_tell_the_listed_points_from_the_scored():
    raw = _load("fleaflicker", "players")
    row = raw["players"][0]
    row["viewingActualPoints"] = {"value": 277.2, "formatted": "277.2"}
    row["requestedGames"] = [{"pointsActual": {"value": 9.5}}, {"pointsActual": {"value": 3.5}}, {}]
    first = flea.parse_fleaflicker_players(raw).row(0, named=True)
    assert (first["listed_points"], first["points"], first["projected_points"]) == (277.2, 13.0, None)


def test_fleaflicker_other_sport_keeps_its_name():
    df = flea.parse_fleaflicker_scoreboard(_load("fleaflicker", "scoreboard_nhl"))
    assert df["sport"].unique().to_list() == ["NHL"] and df["league_id"].unique().to_list() == [12100]
    assert df["is_in_progress"].all() and not df["is_final"].any()


@pytest.mark.parametrize("stem", ["mfl", "fleaflicker"])
def test_fantasy_fixtures_and_columns_name_no_owner(stem):
    for path in (FIXTURES / stem).glob("*.json"):
        text = path.read_text(encoding="utf-8")
        assert not any(k in text for k in ('"owners"', "displayName", "owner_name", "lastSeen", "logoUrl")), path.name
    parsers = {"mfl": mfl, "fleaflicker": flea}[stem]
    columns = {c for table in vars(parsers).values() if isinstance(table, dict) for c in table if isinstance(c, str)}
    assert not {c for c in columns if "owner" in c}


# -- OpenF1 ---------------------------------------------------------------------------------------------------------


def test_openf1_points_of_the_race_move_the_championship():
    result = openf1.parse_openf1_session_result(_load("openf1", "session_result"))
    table = openf1.parse_openf1_championship_drivers(_load("openf1", "championship_drivers"))
    both = table.join(result, on=["session_key", "driver_number"])
    assert both.height == 20 and (both["points_current"] - both["points_start"] == both["points"]).all()
    teams = openf1.parse_openf1_championship_teams(_load("openf1", "championship_teams"))
    drivers = openf1.parse_openf1_drivers(_load("openf1", "drivers")).select("driver_number", "team_name")
    scored = result.join(drivers, on="driver_number").group_by("team_name").agg(pl.col("points").sum())
    won = teams.join(scored, on="team_name")
    assert won.height == 10 and (won["points_current"] - won["points_start"] == won["points"]).all()


def test_openf1_sectors_add_up_to_the_lap():
    laps = openf1.parse_openf1_laps(_load("openf1", "laps")).drop_nulls("lap_duration")
    total = laps.select(pl.sum_horizontal(f"duration_sector_{n}" for n in (1, 2, 3))).to_series()
    assert laps.height >= 19 and ((total - laps["lap_duration"]).abs() < 0.01).all()


def test_openf1_a_lapped_car_has_laps_and_no_seconds():
    raced = openf1.parse_openf1_session_result(_load("openf1", "session_result"))
    lapped = raced.filter(pl.col("laps_behind").is_not_null())
    assert lapped.height > 0 and lapped["gap_to_leader"].null_count() == lapped.height
    assert (lapped["laps"] + lapped["laps_behind"] == raced["laps"].max()).all()
    gaps = openf1.parse_openf1_intervals(_load("openf1", "intervals_lapped"))
    assert set(gaps["laps_behind_leader"]) == {1}
    assert gaps["gap_to_leader"].null_count() == gaps.height and gaps["interval"].null_count() == 0


def test_openf1_qualifying_has_a_time_per_part():
    grid = openf1.parse_openf1_starting_grid(_load("openf1", "starting_grid"))
    result = openf1.parse_openf1_session_result(_load("openf1", "session_result_qualifying"))
    assert result["duration"].null_count() == result.height
    assert [result[f"q{n}_duration"].drop_nulls().len() for n in (1, 2, 3)] == [20, 15, 9]
    front = grid.head(9).join(result, on="driver_number")
    assert front.height == 9 and (front["lap_duration"] == front["q3_duration"]).all()


def test_openf1_start_and_end_are_sent_as_comparisons(monkeypatch):
    seen: dict[str, Any] = {}
    monkeypatch.setattr(sportsdataverse.f1.openf1, "_get", lambda url, params=None, **k: seen.update(params) or {})
    sportsdataverse.openf1_car_data(9839, 4, start="2025-12-07T13:05:00", end="2025-12-07T13:05:05")
    assert (seen["date>"], seen["date<"]) == ("2025-12-07T13:05:00", "2025-12-07T13:05:05")


# -- Sumo-API -------------------------------------------------------------------------------------------------------


def test_sumo_package_is_not_replaced_by_its_module():
    assert sportsdataverse.sumo.__name__ == "sportsdataverse.sumo" and callable(sportsdataverse.sumo_banzuke)


def test_sumo_career_adds_up():
    raw = _load("sumo", "rikishi_stats")
    stats = sumo.parse_sumo_rikishi_stats(raw)
    assert (stats["matches"] == stats["wins"] + stats["losses"]).all()
    assert [stats[c].sum() for c in ("matches", "absences", "yusho")] == [651, 49, 3]
    assert raw["totalMatches"] == 651 and raw["totalAbsences"] == 49 and raw["yusho"] == 3
    assert stats["rikishi_id"].unique().to_list() == [19]


def test_sumo_head_to_head_counts_the_wins():
    raw = _load("sumo", "head_to_head")
    bouts = sumo.parse_sumo_head_to_head(raw)
    assert bouts.filter(pl.col("winner_id") == 19).height == raw["rikishiWins"]
    assert bouts.filter(pl.col("loser_id") == 19).height == raw["opponentWins"]


def test_sumo_the_day_belongs_to_the_banzuke():
    ranks = sumo.parse_sumo_banzuke(_load("sumo", "banzuke"))
    assert ranks["rank_value"].is_sorted() and (ranks["wins"] + ranks["losses"] + ranks["absences"] == 15).all()
    bouts = sumo.parse_sumo_bouts(_load("sumo", "torikumi"))
    east = bouts.join(ranks, left_on="east_id", right_on="rikishi_id")
    assert east.height > 5 and (east["east_rank"] == east["rank"]).all()


def test_sumo_an_undecided_bout_has_no_winner():
    raw = _load("sumo", "torikumi")
    raw["torikumi"][0].update(winnerId=0, winnerEn="", kimarite="")
    first = sumo.parse_sumo_bouts(raw).row(0, named=True)
    assert [first[c] for c in ("winner_id", "loser_id", "winner_shikona", "kimarite")] == [None] * 4


@pytest.mark.parametrize("rows, calls", [(250, 3), (200, 3), (40, 1)])
def test_sumo_reads_a_list_the_api_cuts_to_its_end(monkeypatch, rows, calls):
    asked: list[Any] = []

    def get(url, params=None, **kwargs):
        asked.append((params or {}).get("skip"))
        start = asked[-1] or 0
        return {"items": [{"rikishiId": i} for i in range(start, min(start + 100, rows))], "_request": {}}

    monkeypatch.setattr(sumo_runtime.FEED, "get", get)
    url = "https://www.sumo-api.com/api/ranks"
    assert len(sumo_runtime._get(url, {"bashoId": 202511})["items"]) == rows and len(asked) == calls
    asked.clear()
    assert len(sumo_runtime._get(url, {"bashoId": 202511, "limit": 100})["items"]) == min(rows, 100)
    assert len(asked) == 1


# -- Ultimate Frisbee Association -----------------------------------------------------------------------------------


def test_ufa_events_are_named_and_placed():
    events = ufa.parse_ufa_game_events(_load("ufa", "game_events"))
    assert events["event_type"].null_count() == 0 and set(events["recorded_by"]) == {"home", "away"}
    throws = events.filter(pl.col("event_type").is_in(["Pass", "Goal"]))
    assert throws.height > 40 and throws["thrower_id"].null_count() == throws["receiver_id"].null_count() == 0
    assert throws["thrower_x"].is_between(-27, 27).all() and throws["receiver_y"].is_between(0, 120).all()
    assert (events.filter(pl.col("event_type") == "Goal")["receiver_y"] >= 100).all()
    points = events.filter(pl.col("event_type_id").is_in([1, 2]))
    assert (points["line"].list.len() == 7).all()


def test_ufa_timestamp_is_the_day_of_the_game():
    events = ufa.parse_ufa_game_events(_load("ufa", "game_events"))
    assert events["timestamp"].drop_nulls().dt.date().unique().to_list() == [dt.date(2026, 8, 29)]
    game = ufa.parse_ufa_games(_load("ufa", "games")).filter(pl.col("game_id") == "2026-08-28-MIN-OAK")
    assert game["start_time"][0] == dt.datetime(2026, 8, 29, 0, 0, tzinfo=dt.timezone.utc)


def test_ufa_rates_never_pass_their_attempts():
    for name, parse in (
        ("player_game_stats", ufa.parse_ufa_player_game_stats),
        ("player_stats", ufa.parse_ufa_player_stats),
    ):
        df = parse(_load("ufa", name))
        for made, tried in (
            ("completions", "throw_attempts"),
            ("hucks_completed", "hucks_attempted"),
            ("o_points_scored", "o_points_played"),
            ("d_opportunity_stops", "d_opportunities"),
        ):
            assert (df[made] <= df[tried]).all(), (name, made)
