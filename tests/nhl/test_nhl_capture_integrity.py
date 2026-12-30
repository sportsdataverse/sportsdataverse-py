"""NHL identity and measurement checks against recorded web, club and market feeds."""

import datetime as dt
import gzip
import json
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.nhl import (
    espn_nhl_player_stats,
    nhl_edge_season,
    nhl_microstat_pbp,
    nhl_projected_starters,
    nhl_web_pbp_to_full,
    nhl_web_pbp_to_microstat,
)
from sportsdataverse.nhl import nhl_api_web
from sportsdataverse.nhl._canon_adapt import nhl_record
from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_pbp
from sportsdataverse.nhl.nhl_edge_parsers import parse_edge_sog_details, parse_edge_top10
from sportsdataverse.nhl.nhl_market import _join_market_line
from sportsdataverse.nhl.nhl_player_props import _with_opponent
from tests.nhl.test_nhl_edge_season import JOHNSON, BLIDH, _pages, mod
from tests.nhl.test_nhl_starting_goalies import _run
from tests.test_common_espn_player_stats import _serve

FIX = Path(__file__).parents[1] / "fixtures"
PRED = FIX / "nhl_prediction"


@pytest.fixture
def shootout():
    return json.loads(gzip.decompress((FIX / "nhl_canon/2012020100.json.gz").read_bytes()))["pbp"]


def test_canonical_keys_and_web_rows_preserve_shootout_attempts(shootout):
    plays = shootout["plays"]
    parsed = parse_nhl_web_pbp(shootout)
    assert parsed["event_id"].to_list() == [p["eventId"] for p in plays]
    attempts = [p for p in plays if p["periodDescriptor"]["periodType"] == "SO"]
    assert len(attempts) > 1
    events = nhl_record([shootout])["events"]
    assert set(events["event_key"]) == {f"nhl:{shootout['id']}:{p['eventId']}" for p in plays}
    assert events.filter(pl.col("period_type") == "shootout").height == len(attempts)
    with pytest.raises(ValueError, match="duplicate eventId"):
        nhl_record([{**shootout, "plays": [*plays, attempts[0]]}])


def test_period_clocks_stay_attached_after_ordering(shootout):
    full = nhl_web_pbp_to_full(shootout, include_source_event_id=True)
    expected = {p["eventId"]: (p["periodDescriptor"]["number"], p["timeInPeriod"]) for p in shootout["plays"]}
    assert {
        event: (period, clock)
        for event, period, clock in full.select("source_event_id", "period", "period_time").iter_rows()
    } == expected


def test_microstat_scorers_do_not_reuse_an_event_index(shootout, monkeypatch):
    pbp = nhl_web_pbp_to_microstat(shootout)
    for i, play in enumerate(shootout["plays"]):
        player = play.get("details", {}).get("scoringPlayerId")
        if player is not None:
            assert pbp["scoring_player_id"][i] == str(player)
    with pytest.raises(ValueError, match="duplicate game payload"):
        nhl_web_pbp_to_microstat([shootout, shootout])

    calls = []

    def captured(game_id, *, return_parsed):
        calls.append((game_id, return_parsed))
        return shootout

    monkeypatch.setattr(nhl_api_web, "nhl_web_pbp", captured)
    gid = shootout["id"]
    assert_frame_equal(nhl_microstat_pbp([gid, gid], sleep_seconds=0), pbp)
    assert calls == [(gid, False)]


def test_empty_category_cannot_hide_measured_zeros():
    rows = json.loads((FIX / "nhl_edge/goalie_5v5_top_10.json").read_text(encoding="utf-8"))
    assert_frame_equal(parse_edge_top10({"leaders": [None], "items": rows}), parse_edge_top10({"items": rows}))
    capture = json.loads(gzip.decompress((FIX / "nhl_edge/season_pages_20232024.json.gz").read_bytes()))
    detail = _pages(capture, "skater")[BLIDH]["skater-detail"]
    shots = parse_edge_sog_details(detail)
    assert shots["shots"].to_list() == [zone.get("shots") for zone in detail["sogDetails"]]
    assert 0 in shots["shots"]


def test_both_clubs_request_a_traded_skater_only_once(monkeypatch):
    capture = json.loads(gzip.decompress((FIX / "nhl_edge/season_pages_20232024.json.gz").read_bytes()))
    pages = _pages(capture, "skater")
    calls = []

    def cached(page, entity_id, *args):
        calls.append((page, entity_id))
        return pages[entity_id][page]

    monkeypatch.setattr(mod, "_page", cached)
    frame = nhl_edge_season(2024, player_ids=[JOHNSON, BLIDH, JOHNSON], sleep_seconds=0)
    assert frame["player_id"].to_list() == [JOHNSON, BLIDH]
    assert len(calls) == len(set(calls)) == len(mod.EDGE_SEASON_PAGES["skater"]) * 2


def test_lines_require_the_correct_teams_and_day():
    games = pl.read_parquet(PRED / "results_2023.parquet")
    prices = pl.read_parquet(PRED / "espn_odds_sample.parquet")
    quotes = games.join(prices, on="game_id")
    assert quotes.height > 1
    games = quotes.select("game_id", "date", "home_team", "away_team")
    joined = _join_market_line(games, pl.concat([quotes, quotes]))
    assert joined["close_puck_line_home"].equals(quotes["close_puck_line_home"])
    damaged = quotes.with_columns(
        pl.when(pl.int_range(pl.len()) == 0)
        .then(pl.lit("invalid"))
        .otherwise(pl.col("date").cast(pl.String))
        .alias("date")
    )
    recovered = _join_market_line(games, damaged)["close_puck_line_home"]
    assert recovered[0] is None
    assert recovered[1:].equals(quotes["close_puck_line_home"][1:])
    reversed_teams = quotes.rename({"home_team": "away_team", "away_team": "home_team"})
    shifted = quotes.with_columns(pl.col("date").reverse())
    assert shifted["date"][0] != games["date"][0]
    for bad in (reversed_teams, shifted):
        assert _join_market_line(games, bad)["close_puck_line_home"][0] is None


def test_opponent_join_keeps_players_on_their_side():
    box = pl.read_parquet(PRED / "goalie_box_2026.parquet")
    paired = _with_opponent(box)
    assert paired["player_id"].equals(box["player_id"])
    assert paired["team"].to_list() == box["team_abbrev"].to_list()
    assert paired.filter(pl.col("team") == pl.col("opp_team")).is_empty()
    one = box.filter(pl.col("game_id") == box["game_id"][0])
    assert _with_opponent(one.head(1))["opp_team"][0] is None
    # A mismatched game key from another box cannot create a third opponent.
    foreign = box.filter(~pl.col("team_abbrev").is_in(one["team_abbrev"].to_list())).head(1)
    collision = pl.concat(
        [one, foreign.with_columns(pl.lit(one["game_id"][0], dtype=box.schema["game_id"]).alias("game_id"))]
    )
    ambiguous = _with_opponent(collision)
    assert ambiguous.height == collision.height == ambiguous["opp_team"].null_count()


def test_espn_statistics_attribute_one_total_to_one_athlete(monkeypatch):
    stats = (FIX / "espn/athlete_statistics_core_nhl_3895074_2024.json").read_text(encoding="utf-8")
    calls = _serve(monkeypatch, stats=stats)
    row = espn_nhl_player_stats(athlete_id=3895074, season=2024)
    assert row["athlete_id"].to_list() == [3895074]
    assert row["defensive_shootout_saves"].item() == 0.0
    assert [url for url in calls if "/statistics" in url] == [calls[0]]


def test_unidentified_goalie_cannot_complete_a_starting_pair():
    box = pl.read_parquet(PRED / "starting_goalies_box_2024_2027.parquet")
    schedule = pl.read_parquet(PRED / "starting_goalies_schedule_2027.parquet")
    game = _run(box, schedule).filter(pl.col("game_id") == 2026020403)
    snapshots = pl.read_parquet(FIX / "nhl_pregame/goalies_2026020403.parquet")
    change = dt.datetime(2026, 11, 27, 18, 0, 10, tzinfo=dt.timezone.utc)
    for when, status, player in (
        (change - dt.timedelta(seconds=1), "Expected", 8479979),
        (change, "Confirmed", 8479193),
    ):
        picks = nhl_projected_starters(game, snapshots, as_of=when, include_expected=True)
        assert picks.filter(pl.col("team") == "DAL").select("starter_source", "player_id").rows() == [(status, player)]
    missing = game.with_columns(pl.when(pl.col("team") != "DAL").then(pl.col("player_id")).alias("player_id"))
    assert nhl_projected_starters(missing, snapshots, as_of=change).is_empty()
