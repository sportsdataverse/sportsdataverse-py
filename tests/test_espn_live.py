"""Live ESPN / NHL / MLB smoke tests for the cross-league wrappers.

All tests are gated behind SDV_PY_LIVE_TESTS=1.  Without the env var
every test in this module is skipped so CI never hammers live endpoints.

Run live::

    SDV_PY_LIVE_TESTS=1 pytest tests/test_espn_live.py -v

The live-gating mechanism is shared with the rest of the test suite —
``skip_if_no_live`` is defined once in :mod:`tests.conftest` and applied
as the module-level ``pytestmark`` here so every test in this file
inherits the skip-if-no-live behavior.
"""

from __future__ import annotations

import pytest

from tests.conftest import skip_if_no_live

# Apply the shared skip marker to every test in this module.
pytestmark = skip_if_no_live


# ===========================================================================
# 1. Per-league teams_site count assertions (7 tests)
# ===========================================================================


def test_espn_nba_teams_site_returns_30_teams():
    from sportsdataverse.nba.nba_espn_ext import espn_nba_teams_site

    payload = espn_nba_teams_site(return_parsed=False)
    sports = payload.get("sports", [{}])
    teams = sports[0].get("leagues", [{}])[0].get("teams") or []
    assert len(teams) == 30, f"expected 30 NBA teams, got {len(teams)}"


def test_espn_mbb_teams_site_returns_many_teams():
    from sportsdataverse.mbb.mbb_espn_ext import espn_mbb_teams_site

    payload = espn_mbb_teams_site(return_parsed=False)
    sports = payload.get("sports", [{}])
    teams = sports[0].get("leagues", [{}])[0].get("teams") or []
    # ~350 DI programs; be loose to survive ESPN roster churn
    assert len(teams) >= 300, f"expected >=300 MBB teams, got {len(teams)}"


def test_espn_wnba_teams_site_returns_wnba_teams():
    from sportsdataverse.wnba.wnba_espn_ext import espn_wnba_teams_site

    payload = espn_wnba_teams_site(return_parsed=False)
    sports = payload.get("sports", [{}])
    teams = sports[0].get("leagues", [{}])[0].get("teams") or []
    # WNBA has been expanding: 12 (2023) → 13 (2024) → 15 (2025+).
    # Assert a stable lower bound rather than an exact count.
    assert len(teams) >= 12, f"expected >=12 WNBA teams, got {len(teams)}"


def test_espn_wbb_teams_site_returns_many_teams():
    from sportsdataverse.wbb.wbb_espn_ext import espn_wbb_teams_site

    payload = espn_wbb_teams_site(return_parsed=False)
    sports = payload.get("sports", [{}])
    teams = sports[0].get("leagues", [{}])[0].get("teams") or []
    assert len(teams) >= 300, f"expected >=300 WBB teams, got {len(teams)}"


def test_espn_cfb_teams_site_returns_many_teams():
    from sportsdataverse.cfb.cfb_espn_ext import espn_cfb_teams_site

    payload = espn_cfb_teams_site(return_parsed=False)
    sports = payload.get("sports", [{}])
    teams = sports[0].get("leagues", [{}])[0].get("teams") or []
    # B-GB-26: no escape hatch for an empty answer -- an empty teams list is the regression this
    # test exists to catch (a transient upstream hiccup was once skipped here and stayed green).
    assert len(teams) >= 200, f"expected >=200 CFB teams, got {len(teams)}"


def test_espn_nfl_teams_site_returns_32_teams():
    from sportsdataverse.nfl.nfl_espn_ext import espn_nfl_teams_site

    payload = espn_nfl_teams_site(return_parsed=False)
    sports = payload.get("sports", [{}])
    teams = sports[0].get("leagues", [{}])[0].get("teams") or []
    assert len(teams) == 32, f"expected 32 NFL teams, got {len(teams)}"


def test_espn_mlb_teams_site_returns_30_teams():
    from sportsdataverse.mlb.mlb_espn_ext import espn_mlb_teams_site

    payload = espn_mlb_teams_site(return_parsed=False)
    sports = payload.get("sports", [{}])
    teams = sports[0].get("leagues", [{}])[0].get("teams") or []
    assert len(teams) == 30, f"expected 30 MLB teams, got {len(teams)}"


# ===========================================================================
# 2. Per-league scoreboard returns events (NBA + MLB)
# ===========================================================================


def test_espn_nba_scoreboard_returns_events_for_known_date():
    from sportsdataverse.nba.nba_espn_ext import espn_nba_scoreboard

    # Christmas Day 2024 — historically game-heavy
    payload = espn_nba_scoreboard(dates=20241225, return_parsed=False)
    events = payload.get("events") or []
    assert sorted(e["shortName"] for e in events) == ["DEN @ PHX", "LAL @ GS", "MIN @ DAL", "PHI @ BOS", "SA @ NY"]


def test_espn_mlb_scoreboard_returns_events_for_known_date():
    from sportsdataverse.mlb.mlb_espn_ext import espn_mlb_scoreboard

    # Opening Day 2024 — full slate of games
    payload = espn_mlb_scoreboard(dates=20240320, return_parsed=False)
    events = payload.get("events") or []
    # the Seoul Series opener plus the spring-training slate
    assert len(events) == 13, len(events)
    assert ("401568469", "LAD VS SD") in [(e["id"], e["shortName"]) for e in events]


# ===========================================================================
# 3. Web v3 athlete_overview returns content (NBA + MLB)
# ===========================================================================


def test_espn_nba_player_overview_lebron():
    from sportsdataverse.nba.nba_espn_ext import espn_nba_player_overview

    # LeBron James ESPN id = 1966
    payload = espn_nba_player_overview(athlete_id=1966, return_parsed=False)
    assert {"statistics", "gameLog", "news", "awards"} <= set(payload), sorted(payload)


def test_espn_mlb_player_overview_aaron_judge():
    from sportsdataverse.mlb.mlb_espn_ext import espn_mlb_player_overview

    # Aaron Judge ESPN id = 33192
    payload = espn_mlb_player_overview(athlete_id=33192, return_parsed=False)
    assert {"statistics", "gameLog", "news", "awards"} <= set(payload), sorted(payload)


# ===========================================================================
# 4. Per-league conferences / groups (CFB)
# ===========================================================================


def test_espn_cfb_conferences_returns_groups():
    from sportsdataverse.cfb.cfb_espn_ext import espn_cfb_conferences

    payload = espn_cfb_conferences(return_parsed=False)
    assert isinstance(payload, dict), "expected a dict response"
    # The groups endpoint wraps its list under 'groups' or 'items'
    assert "groups" in payload or "items" in payload, (
        f"expected 'groups' or 'items' key, got keys: {list(payload.keys())}"
    )


# ===========================================================================
# 5. NHL api-web (3 tests)
# ===========================================================================


def test_nhl_web_standings_returns_standings_list():
    from sportsdataverse.nhl.nhl_api_web import nhl_standings

    # Use a past date from the 2023-24 regular season to get stable data
    payload = nhl_standings(date="2024-04-01", return_parsed=False)
    assert isinstance(payload, dict), "expected a dict response"
    standings = payload.get("standings") or []
    assert len(standings) >= 32, f"expected >=32 team rows in standings, got {len(standings)}"


def test_nhl_web_schedule_returns_game_week():
    from sportsdataverse.nhl.nhl_api_web import nhl_web_schedule

    # A specific past regular-season date guaranteed to have games
    payload = nhl_web_schedule(date="2024-01-15", return_parsed=False)
    game_week = payload.get("gameWeek") or []
    assert [day["date"] for day in game_week] == [f"2024-01-{d}" for d in range(15, 22)]
    assert [len(day.get("games") or []) for day in game_week] == [10, 8, 2, 11, 4, 12, 6]


def test_nhl_web_roster_toronto_2024():
    from sportsdataverse.nhl.nhl_api_web import nhl_roster

    # TOR 2024 (end-year → "20232024")
    payload = nhl_roster(team="TOR", season=2024, return_parsed=False)
    assert isinstance(payload, dict), "expected a dict response"
    forwards = payload.get("forwards") or []
    defense = payload.get("defensemen") or []
    goalies = payload.get("goalies") or []
    total = len(forwards) + len(defense) + len(goalies)
    assert total >= 20, f"expected >=20 players on TOR 2024 roster, got {total}"


# ===========================================================================
# 6. MLB Stats API (2 tests)
# ===========================================================================


def test_mlb_teams_returns_30_teams_for_2024():
    # mlb_teams is an irregular (multi-param) wrapper kept hand-written in
    # mlb_api_extra after the codegen cutover; import from the package namespace,
    # which re-exports both the generated mlb_api wrappers and the residuals.
    from sportsdataverse.mlb import mlb_teams

    payload = mlb_teams(season=2024)
    teams = payload.get("teams") or []
    # MLB roster includes 30 active franchises; some responses also include
    # Spring Training or historical entries so >=30 is the safe assertion.
    assert len(teams) >= 30, f"expected >=30 MLB teams for 2024, got {len(teams)}"


def test_mlb_schedule_opening_day_2024_returns_games():
    # mlb_schedule is a hand-written residual in mlb_api_extra (it forwards
    # arbitrary **filters); import from the package namespace, which re-exports it.
    from sportsdataverse.mlb import mlb_schedule

    payload = mlb_schedule(date="2024-03-20", sport_id=1)
    dates = payload.get("dates") or []
    all_games = [g for d in dates for g in (d.get("games") or [])]
    assert len(all_games) == 13, len(all_games)
    seoul = next(g for g in all_games if g["gamePk"] == 745444)
    teams = (seoul["teams"]["away"]["team"]["name"], seoul["teams"]["home"]["team"]["name"])
    assert teams == ("Los Angeles Dodgers", "San Diego Padres")


# ===========================================================================
# 7. Savant Statcast leaderboard (1 test)
# ===========================================================================


def test_statcast_leaderboard_expected_statistics_2024_nonempty():
    from sportsdataverse.mlb import mlb_statcast_leaderboard_expected_stats

    result = mlb_statcast_leaderboard_expected_stats(type="batter", year=2024)
    # a parsed polars frame by default: one qualified batter per row
    assert {"player_id", "year", "pa", "ba", "est_ba", "woba"} <= set(result.columns), result.columns
    assert result.height >= 100 and result["year"].cast(int).unique().to_list() == [2024]
    # If it's a dict with a non-empty content, accept that too
    if hasattr(result, "__len__"):
        assert len(result) > 0, f"result is empty: {type(result)}"


# ===========================================================================
# 8. Cross-league pattern: smoke-test the factory
# ===========================================================================


def test_espn_nfl_scoreboard_is_callable_with_correct_name():
    from sportsdataverse.nfl.nfl_espn_ext import espn_nfl_scoreboard

    assert callable(espn_nfl_scoreboard), "espn_nfl_scoreboard must be callable"
    assert espn_nfl_scoreboard.__name__ == "espn_nfl_scoreboard", (
        f"__name__ mismatch: got {espn_nfl_scoreboard.__name__!r}"
    )


def test_espn_mlb_scoreboard_is_callable_with_correct_name():
    from sportsdataverse.mlb.mlb_espn_ext import espn_mlb_scoreboard

    assert callable(espn_mlb_scoreboard), "espn_mlb_scoreboard must be callable"
    assert espn_mlb_scoreboard.__name__ == "espn_mlb_scoreboard", (
        f"__name__ mismatch: got {espn_mlb_scoreboard.__name__!r}"
    )


# ===========================================================================
# 10. NCAA recruits (CFB 2024)
# ===========================================================================


def test_espn_cfb_season_recruits_2024_returns_items():
    from sportsdataverse.cfb.cfb_espn_ext import espn_cfb_recruits

    payload = espn_cfb_recruits(season=2024, limit=10, return_parsed=False)
    assert isinstance(payload, dict), "expected a dict response"
    # Core v2 season_recruits wraps its list under 'items' (paginated response)
    items = payload.get("items") or []
    assert isinstance(items, list), f"expected 'items' to be a list, got {type(items)}"
    # If data is available there should be recruits; tolerate empty for off-season
    # by checking the key exists rather than enforcing > 0
    assert "items" in payload, f"expected 'items' key in response, got keys: {list(payload.keys())}"


# ===========================================================================
# 11. WNBA parity for the universal _common_espn_parsers
# ===========================================================================
#
# The parsers in sportsdataverse._common_espn_parsers are league-agnostic by
# design — they accept the raw Dict that any espn_{league}_* wrapper returns.
# These tests prove that claim for WNBA specifically (the historically thinnest
# data surface) by chaining one wrapper call with one parser call, and
# asserting that the parser returns a polars DataFrame with > 0 rows for
# every applicable endpoint.


def test_parse_teams_handles_wnba_payload():
    import polars as pl

    from sportsdataverse._common_espn_parsers import parse_teams
    from sportsdataverse.wnba.wnba_espn_ext import espn_wnba_teams_site

    raw = espn_wnba_teams_site(return_parsed=False)
    df = parse_teams(raw)
    assert isinstance(df, pl.DataFrame), f"expected polars frame, got {type(df)}"
    assert df.height >= 12, f"expected >=12 WNBA team rows from parse_teams, got {df.height}"


def test_parse_scoreboard_handles_wnba_payload():
    import polars as pl

    from sportsdataverse._common_espn_parsers import parse_scoreboard
    from sportsdataverse.wnba.wnba_espn_ext import espn_wnba_scoreboard

    # July 7 2024 — guaranteed mid-season WNBA slate
    raw = espn_wnba_scoreboard(dates=20240707, return_parsed=False)
    df = parse_scoreboard(raw)
    assert isinstance(df, pl.DataFrame)
    # ids are Int64 at the parser boundary (CLAUDE.md "ID column types"); ESPN ships them as strings
    assert df["game_id"].to_list() == [int(e["id"]) for e in raw["events"]] and df.height == 4
    assert df.schema["game_id"] == pl.Int64  # values alone would also pass an integral Float64 or Int32


def test_parse_standings_handles_wnba_payload():
    import polars as pl

    from sportsdataverse._common_espn_parsers import parse_standings
    from sportsdataverse.wnba.wnba_espn_ext import espn_wnba_standings_site

    raw = espn_wnba_standings_site(return_parsed=False)
    df = parse_standings(raw)
    assert isinstance(df, pl.DataFrame)
    # WNBA standings have one row per team; minimum 12 across history
    assert df.height >= 12, f"expected >=12 WNBA standing rows, got {df.height}"


def test_parse_athlete_overview_handles_wnba_payload():
    import polars as pl

    from sportsdataverse._common_espn_parsers import parse_athlete_overview
    from sportsdataverse.wnba.wnba_espn_ext import espn_wnba_player_overview

    # A'ja Wilson — ESPN id 3149391, perennial MVP candidate
    raw = espn_wnba_player_overview(athlete_id=3149391, return_parsed=False)
    df = parse_athlete_overview(raw)
    assert isinstance(df, pl.DataFrame), f"expected polars frame, got {type(df)}"
    # one row per statistics split, with the split's own games-played cell
    splits = raw["statistics"]["splits"]
    assert df["split_name"].to_list() == [sp["displayName"] for sp in splits] and len(splits) > 0
    assert df["games_played"].to_list() == [sp["stats"][0] for sp in splits]


def test_parse_leaders_handles_wnba_payload():
    import polars as pl

    from sportsdataverse._common_espn_parsers import parse_leaders
    from sportsdataverse.wnba.wnba_espn_ext import espn_wnba_leaders

    raw = espn_wnba_leaders(season=2024, return_parsed=False)
    df = parse_leaders(raw)
    assert isinstance(df, pl.DataFrame)
    # one row per athlete, not the flattened envelope
    assert df["athlete_id"].to_list() == [int(a["athlete"]["id"]) for a in raw["athletes"]]


def test_cfb_leaders_category_takes_group_prefix():
    """Football wants ``<group>:<category>``: ``offense:passing`` ranks passers, a bare ``passing`` is a 400."""
    from sportsdataverse.cfb.cfb_espn_ext import espn_cfb_leaders

    df = espn_cfb_leaders(season=2023, category="offense:passing", limit=5)
    assert df.height == 5 and df["passing_passing_yards"].null_count() < 5
    with pytest.raises(ValueError, match="400"):
        espn_cfb_leaders(season=2023, category="passing", limit=5)


# ===========================================================================
# 12. return_parsed=True shim on bound wrappers
# ===========================================================================
#
# Every wrapper whose short name is registered in
# sportsdataverse._common_espn_parsers.ENDPOINT_PARSERS now accepts an
# optional ``return_parsed=True`` kwarg that dispatches the raw response
# through the corresponding parser.  These tests verify the contract end
# to end against a live ESPN endpoint.


def test_return_parsed_true_routes_through_registered_parser():
    import polars as pl

    from sportsdataverse.nba.nba_espn_ext import espn_nba_teams_site

    df = espn_nba_teams_site(return_parsed=True)
    assert isinstance(df, pl.DataFrame), f"expected polars DataFrame from return_parsed=True, got {type(df)}"
    assert df.height >= 30, f"expected >=30 NBA team rows via return_parsed, got {df.height}"


def test_return_parsed_with_return_as_pandas_returns_pandas():
    import pandas as pd

    from sportsdataverse.nba.nba_espn_ext import espn_nba_teams_site

    df = espn_nba_teams_site(return_parsed=True, return_as_pandas=True)
    assert isinstance(df, pd.DataFrame), f"expected pandas DataFrame, got {type(df)}"
    assert len(df) >= 30


def test_return_parsed_false_keeps_raw_dict():
    from sportsdataverse.nba.nba_espn_ext import espn_nba_teams_site

    raw = espn_nba_teams_site(return_parsed=False)  # 0.0.54 default is True; opt out for the Dict
    assert isinstance(raw, dict), f"expected raw dict when return_parsed=False, got {type(raw)}"
    # Confirm raw shape preserved
    assert "sports" in raw, f"raw payload missing 'sports' key — got {list(raw)[:3]}"


# ===========================================================================
# 13. NHL EDGE parser layer
# ===========================================================================


@pytest.mark.xfail(
    reason=(
        "NHL EDGE *_top_10 endpoints (skater_shot_speed_top_10 and 11 siblings) "
        "return 404 upstream as of 2026-05-23. The OpenAPI spec lists them but "
        "they're not live. The wrappers + parse_edge_top10 are kept for "
        "forward-compatibility per CHANGELOG 0.0.51. Will XPASS (and this "
        "marker can be removed) once the endpoint is restored."
    ),
    strict=False,
    raises=Exception,
)
def test_parse_edge_top10_handles_live_leaderboard():
    import polars as pl

    from sportsdataverse.nhl.nhl_edge import nhl_edge_skater_shot_speed_top_10
    from sportsdataverse.nhl.nhl_edge_parsers import parse_edge_top10

    raw = nhl_edge_skater_shot_speed_top_10(positions="all", sort_by="maxSpeed", return_parsed=False)
    df = parse_edge_top10(raw)
    assert isinstance(df, pl.DataFrame), f"expected polars DataFrame, got {type(df)}"
    rows = next(v for v in raw.values() if isinstance(v, list))
    assert df.height == len(rows) == 10


def test_parser_for_edge_falls_back_to_generic():
    from sportsdataverse.nhl.nhl_edge_parsers import (
        parse_edge_detail,
        parse_edge_payload,
        parse_edge_top10,
        parser_for_edge,
    )

    # Registered: top-10 → parse_edge_top10
    assert parser_for_edge("nhl_edge_skater_shot_speed_top_10") is parse_edge_top10
    # Registered: detail → parse_edge_detail
    assert parser_for_edge("nhl_edge_skater_detail") is parse_edge_detail
    # Unknown name → generic fallback
    assert parser_for_edge("nhl_edge_does_not_exist") is parse_edge_payload


# ===========================================================================
# 14. NCAA basketball + CFB live coverage
# ===========================================================================
#
# The existing 13 sections cover live integration for NBA / WNBA / NFL /
# NHL / MLB. This section adds equivalent coverage for the 3 NCAA-side
# leagues (CFB / MBB / WBB) so the live-test suite is symmetric across
# all 8 ESPN leagues. Tests are intentionally loose on row counts
# because NCAA season schedules vary by sport (CFB is fall-only,
# basketball is winter-only).


def test_espn_cfb_team_roster_live():
    """CFB rosters use the position-grouped shape (offense / defense /
    specialTeam). The return_parsed shim should produce a multi-row
    frame with the position_group column."""
    from sportsdataverse.cfb.cfb_espn_ext import espn_cfb_team_roster

    df = espn_cfb_team_roster(team_id=333, return_parsed=True)  # Alabama
    assert df.height >= 50, f"expected >=50 CFB roster rows (typical full team), got {df.height}"
    assert "position_group" in df.columns, "CFB roster should be position-grouped (offense/defense/specialTeam)"


def _published_roster(fetch, team_id, league):
    """The raw athletes, asserting an empty list only in ESPN's between-seasons window (B-GB-26).

    Between seasons ESPN rolls the roster endpoint to the next season year and serves it EMPTY
    until programs are repopulated -- observed 2026-07-28, when every sampled MBB program (Duke,
    UNC, Kansas, Michigan St, Florida St, Kentucky) returned 0 athletes under season=2027 while WBB
    was still serving 2026 rosters. An empty roster is accepted only for a PRESEASON payload
    (season type 1); the caller then asserts the parser emits exactly the athletes ESPN shipped.
    """
    raw = fetch(team_id=team_id, return_parsed=False)
    athletes = (raw or {}).get("athletes") or []
    season = (raw or {}).get("season") or {}
    assert athletes or season.get("type") == 1, f"ESPN shipped no {league} roster for team {team_id} in {season}"
    return athletes


def test_espn_mbb_team_roster_live():
    """NCAA M basketball roster uses the flat shape (no position
    groups), matching NBA / WNBA convention."""
    from sportsdataverse.mbb.mbb_espn_ext import espn_mbb_team_roster

    athletes = _published_roster(espn_mbb_team_roster, 150, "MBB")  # Duke
    df = espn_mbb_team_roster(team_id=150, return_parsed=True)
    assert df.height == len(athletes), f"{len(athletes)} athletes shipped, {df.height} parsed"
    assert not athletes or ("first_name" in df.columns or "last_name" in df.columns)


def test_espn_wbb_team_roster_live():
    from sportsdataverse.wbb.wbb_espn_ext import espn_wbb_team_roster_site as espn_wbb_team_roster

    # WBB hits the same offseason-empty window as MBB, just on a different date.
    athletes = _published_roster(espn_wbb_team_roster, 41, "WBB")  # UConn
    df = espn_wbb_team_roster(team_id=41, return_parsed=True)
    assert df.height == len(athletes), f"{len(athletes)} athletes shipped, {df.height} parsed"


def test_espn_cfb_news_live():
    from sportsdataverse.cfb.cfb_espn_ext import espn_cfb_news

    df = espn_cfb_news(limit=5, return_parsed=True)
    assert df.height >= 1, f"expected >=1 CFB article, got {df.height}"
    assert "headline" in df.columns


def test_espn_mbb_news_live():
    from sportsdataverse.mbb.mbb_espn_ext import espn_mbb_news

    df = espn_mbb_news(limit=5, return_parsed=True)
    assert df.height >= 1, f"expected >=1 MBB article, got {df.height}"
    assert df["headline"].null_count() == 0


def test_espn_wbb_news_live():
    from sportsdataverse.wbb.wbb_espn_ext import espn_wbb_news

    df = espn_wbb_news(limit=5, return_parsed=True)
    assert df.height >= 1, f"expected >=1 WBB article, got {df.height}"
    assert df["headline"].null_count() == 0


def test_espn_cfb_team_schedule_live():
    """CFB team schedule may be off-season at test time (college
    football is fall-only). Tolerate the empty case but require a
    non-empty raw payload structure either way."""
    from sportsdataverse.cfb.cfb_espn_ext import espn_cfb_team_schedule

    raw = espn_cfb_team_schedule(team_id=333, return_parsed=False)  # Alabama
    assert isinstance(raw, dict), f"expected dict, got {type(raw)}"
    # Raw payload always has 'team' identifier and 'requestedSeason' even
    # when the schedule is empty
    assert "team" in raw or "events" in raw, f"unexpected schedule shape — top keys: {list(raw)[:5]}"


def test_espn_mbb_team_schedule_live():
    """NCAA M basketball team schedule should have ~30 games during the
    season (Nov-Mar). Captures outside that window may return empty —
    accept either the populated or the empty case."""
    from sportsdataverse.mbb.mbb_espn_ext import espn_mbb_team_schedule

    df = espn_mbb_team_schedule(team_id=150, return_parsed=True)
    # If we're in-season we expect >=10 games; if off-season, df is empty.
    assert df.height == 0 or df.height >= 10, f"expected 0 or >=10 MBB schedule rows, got {df.height}"


def test_espn_wbb_team_schedule_live():
    from sportsdataverse.wbb.wbb_espn_ext import espn_wbb_team_schedule

    df = espn_wbb_team_schedule(team_id=41, return_parsed=True)
    assert df.height == 0 or df.height >= 10, f"expected 0 or >=10 WBB schedule rows, got {df.height}"


# ===========================================================================
# 15. NCAA summary endpoint live tests
# ===========================================================================
#
# The NBA/MLB/NFL/NHL/WNBA fixtures already exercise parse_summary
# offline; this section adds *live* coverage for the 3 NCAA leagues
# using the championship events that won't disappear from ESPN's cache.
# Tests use well-archived past games to stay stable year-round.


def test_espn_mbb_summary_live_full_dispatch():
    """2024 NCAA M Championship Purdue @ UConn — verify the full
    parse_summary dispatcher produces all 21 sub-frames from a live
    fetch, with the football-only sections empty as expected."""
    from sportsdataverse._common_espn_parsers import (
        SUMMARY_SECTION_PARSERS,
        parse_summary,
    )
    from sportsdataverse.mbb.mbb_espn_ext import espn_mbb_summary

    raw = espn_mbb_summary(event_id=401638645, return_parsed=False)
    assert isinstance(raw, dict), f"expected dict, got {type(raw)}"
    out = parse_summary(raw)
    assert set(out) == set(SUMMARY_SECTION_PARSERS), "dispatcher returned different sections than registry"
    # Non-football leagues should have populated boxscore_player + plays
    assert out["boxscore_player"].height >= 20, f"expected >=20 athletes, got {out['boxscore_player'].height}"
    assert out["plays"].height >= 100, f"expected >=100 plays, got {out['plays'].height}"
    # Basketball doesn't use the football-only sections
    assert out["drives"].height == 0
    assert out["drive_plays"].height == 0


def test_espn_wbb_summary_live_works_via_return_parsed_shim():
    """2024 NCAA W Championship Iowa @ SC — exercise the
    return_parsed=True shim end to end (espn_wbb_summary with the
    kwarg should route through parse_summary)."""
    from sportsdataverse.wbb.wbb_espn_ext import espn_wbb_summary

    out = espn_wbb_summary(event_id=401637613, return_parsed=True)
    # parse_summary returns a dict of sub-frames (not a single frame)
    assert isinstance(out, dict)
    # Boxscore + plays should always have data for a championship game
    assert out["boxscore_player"].height >= 20
    assert out["plays"].height >= 100


def test_espn_cfb_summary_live_uses_football_pattern():
    """2025 CFB National Championship OSU @ ND — verify CFB uses the
    same drives.previous[]/scoringPlays football pattern as NFL, not
    the top-level plays[] pattern of basketball/hockey/baseball."""
    from sportsdataverse._common_espn_parsers import parse_summary
    from sportsdataverse.cfb.cfb_espn_ext import espn_cfb_summary

    out = parse_summary(espn_cfb_summary(event_id=401677192, return_parsed=False))
    # ESPN intermittently returns an empty summary for this fixed historical game
    # (transient 200 / rate-limit). The football-vs-basketball pattern can't be
    # verified without data, so skip rather than hard-fail on an empty payload.
    # B-GB-26: no escape hatch for an empty summary -- that is the regression this test exists to catch.
    # CFB football: top-level plays[] is empty, drives.previous[] populated
    assert out["plays"].height == 0
    assert out["drives"].height >= 10, f"expected >=10 drives, got {out['drives'].height}"
    # drive_plays unrolls drives[i].plays[] for true PBP parity
    assert out["drive_plays"].height >= 50
    # scoringPlays present for football
    assert out["scoring_plays"].height >= 1
    # CFB rosters are huge (~70-80 game-day squad per team) — but ESPN ships the
    # boxscore section independently of the drive data and intermittently returns
    # it empty for this historical game even when drives/plays are fully populated
    # (observed on a CI runner: drives>=10 yet boxscore_player==0). This test's
    # real subject is the football drives/scoringPlays *pattern* asserted above,
    # so only check the roster size when ESPN actually shipped a boxscore.
    if out["boxscore_player"].height > 0:
        assert out["boxscore_player"].height >= 50


# ===========================================================================
# 16. MLB Statcast pitch-search + chunking + truncation guard
# ===========================================================================
#
# The existing test_statcast_leaderboard_expected_statistics_2024_nonempty
# covers one of the 9 statcast_leaderboard_* endpoints. This section
# adds coverage for the pitch-by-pitch search surface itself — the
# raise-on-truncation guard, the auto-chunked variant that handles
# multi-week ranges, and the small-range happy path.


def test_statcast_search_returns_polars_frame_for_small_date_range():
    """A 2-day mid-season slice fits well under the 25k cap and should
    return a polars DataFrame with the expected wide pitch-level schema."""
    from sportsdataverse.mlb import mlb_statcast_search

    df = mlb_statcast_search(start_dt="2024-06-15", end_dt="2024-06-16")
    # The exact row count varies by query day, but a full slate of MLB
    # games typically ships >=4,000 pitches per day league-wide.
    try:
        import polars as pl

        assert isinstance(df, pl.DataFrame), f"expected polars, got {type(df)}"
        assert df.height > 1000, f"expected >1000 pitches over 2 days, got {df.height}"
    except ImportError:
        # Fallback for pandas-only environments
        assert len(df) > 1000


def test_statcast_search_auto_chunks_multi_week_range():
    """A 3-week range exceeds the 25k cap in a single response, so
    ``mlb_statcast_search`` must auto-chunk and stitch client-side without
    raising.

    ``chunk_days=3`` is intentional: a peak-season MLB week (~5k
    pitches/day × 7 = 35k) blows past the 25k Savant cap on a single
    7-day chunk. 3-day chunks (~12-15k pitches each) keep every request
    under the cap while still requiring ~7 chunks across the 21-day
    range — exercising the loop, the stitch, and the cross-chunk concat."""
    from sportsdataverse.mlb import mlb_statcast_search

    df = mlb_statcast_search(
        start_dt="2024-06-01",
        end_dt="2024-06-21",
        chunk_days=3,
    )
    try:
        import polars as pl

        assert isinstance(df, pl.DataFrame)
        # 3 weeks at ~4,000-5,000 pitches/day = ~80,000-100,000 pitches
        assert df.height > 25_000, f"expected chunked total >25k pitches (proves stitching), got {df.height}"
    except ImportError:
        assert len(df) > 25_000


def test_statcast_search_handles_full_week_without_raising():
    """An unfiltered 7-day range blows past the 25k single-response cap.
    ``mlb_statcast_search`` must transparently re-chunk (halving the
    window) and return a stitched frame larger than the cap rather than
    raising or silently truncating."""
    from sportsdataverse.mlb import mlb_statcast_search

    df = mlb_statcast_search(start_dt="2024-07-08", end_dt="2024-07-14", chunk_days=7)
    try:
        import polars as pl

        assert isinstance(df, pl.DataFrame)
        assert df.height > 25_000, f"auto re-chunk should exceed the single-response cap, got {df.height}"
    except ImportError:
        assert len(df) > 25_000


def test_statcast_search_minors_returns_milb_pitches():
    """The minor-league CSV route returns the same wide pitch schema."""
    from sportsdataverse.mlb import mlb_statcast_search_minors

    df = mlb_statcast_search_minors(start_dt="2024-06-01", end_dt="2024-06-02", chunk_days=2)
    try:
        import polars as pl

        assert isinstance(df, pl.DataFrame)
        assert df.height > 100, f"expected MiLB pitches over 2 days, got {df.height}"
    except ImportError:
        assert len(df) > 100


def test_statcast_gamefeed_parses_pitch_rows():
    """The /gf feed parses to one row per pitch (team_home + team_away)."""
    from sportsdataverse.mlb import mlb_statcast_gamefeed

    df = mlb_statcast_gamefeed(game_pk=745444)
    try:
        import polars as pl

        assert isinstance(df, pl.DataFrame)
        assert df.height > 100, f"expected >100 tracked pitches, got {df.height}"
        assert "pitch_type" in df.columns
    except ImportError:
        assert len(df) > 100


# ===========================================================================
# 17. NCAA return_parsed shim contract — raw Dict ↔ polars frame round-trip
# ===========================================================================
#
# Section 14 already verifies that NCAA wrappers (CFB/MBB/WBB × roster/
# news/schedule) work with return_parsed=True. This section additionally
# proves the contract that's central to the parser layer: the same
# wrapper call with vs. without return_parsed=True returns equivalent
# data — raw Dict on omission, polars frame on opt-in, pandas on
# return_as_pandas=True. Catches any regression where the shim either
# returns a partial frame OR fails to route through the parser at all.


@pytest.mark.parametrize(
    "league,team_id,parser_name",
    [
        ("cfb", 333, "parse_team_roster"),  # Alabama (position-grouped)
        ("mbb", 150, "parse_team_roster"),  # Duke (flat)
        ("wbb", 41, "parse_team_roster"),  # UConn (flat)
    ],
)
def test_ncaa_team_roster_return_parsed_round_trip(league, team_id, parser_name):
    """Verify the three calling modes (raw / polars / pandas) all return
    consistent data. The raw payload's athletes[] should produce the
    same number of player rows as the parsed frame."""
    import pandas as pd
    import polars as pl

    from sportsdataverse._common_espn_parsers import (
        ENDPOINT_PARSERS,
        parse_team_roster,
    )

    # Resolve the wrapper from the league extension module
    module = __import__(f"sportsdataverse.{league}.{league}_espn_ext", fromlist=["espn_*"])
    wrapper = getattr(module, f"espn_{league}_team_roster")

    # Three calling modes
    raw = wrapper(team_id=team_id, return_parsed=False)
    df_pl = wrapper(team_id=team_id, return_parsed=True)
    df_pd = wrapper(team_id=team_id, return_parsed=True, return_as_pandas=True)

    assert isinstance(raw, dict), f"raw should be Dict, got {type(raw)}"
    assert isinstance(df_pl, pl.DataFrame), f"polars expected, got {type(df_pl)}"
    assert isinstance(df_pd, pd.DataFrame), f"pandas expected, got {type(df_pd)}"
    # Both DataFrame variants should agree on row count
    assert df_pl.height == len(df_pd), f"polars/pandas row count mismatch: {df_pl.height} vs {len(df_pd)}"
    # And the registry should route to parse_team_roster
    assert ENDPOINT_PARSERS["team_roster"] is parse_team_roster
    # Re-running the parser on the raw payload should produce the same shape
    df_again = parse_team_roster(raw)
    assert df_again.shape == df_pl.shape, f"direct vs shim shape mismatch: {df_again.shape} vs {df_pl.shape}"


@pytest.mark.parametrize(
    "league,team_id",
    [
        ("cfb", 333),
        ("mbb", 150),
        ("wbb", 41),
    ],
)
def test_ncaa_team_schedule_return_parsed_handles_offseason(league, team_id):
    """The schedule wrapper gives one row per event in the payload, whatever part of the season it is.

    Without a season the route answers for the current season type: nothing in the off-season, the whole
    regular season (10 or more games) during it, and in the postseason it can be that team's postseason
    games alone, down to a single bowl (Alabama, 2026-12-18: 1 row). An event that does not state its
    season type counts as regular season, so a short schedule passes only when every game is postseason."""
    import polars as pl

    module = __import__(f"sportsdataverse.{league}.{league}_espn_ext", fromlist=["espn_*"])
    wrapper = getattr(module, f"espn_{league}_team_schedule")

    events = wrapper(team_id=team_id, return_parsed=False).get("events") or []
    df = wrapper(team_id=team_id, return_parsed=True)
    assert isinstance(df, pl.DataFrame)
    assert df.height == len(events), f"{league}: {len(events)} events parsed into {df.height} rows"
    postseason = bool(events) and all((e.get("seasonType") or {}).get("type") == 3 for e in events)
    assert postseason or df.height == 0 or df.height >= 10, (
        f"{league}: expected 0 or >=10 rows outside the postseason, got {df.height}"
    )


@pytest.mark.parametrize("league", ["cfb", "mbb", "wbb"])
def test_ncaa_news_return_parsed_matches_direct_parse_news(league):
    """The return_parsed=True shim on the news wrapper must produce the
    same DataFrame as calling parse_news directly on the raw payload —
    i.e. the shim isn't dropping or mangling rows."""
    from sportsdataverse._common_espn_parsers import parse_news

    module = __import__(f"sportsdataverse.{league}.{league}_espn_ext", fromlist=["espn_*"])
    wrapper = getattr(module, f"espn_{league}_news")

    raw = wrapper(limit=5, return_parsed=False)
    df_a = parse_news(raw)
    df_b = wrapper(limit=5, return_parsed=True)
    assert df_a.shape == df_b.shape, f"{league}: shim vs direct shape mismatch: {df_a.shape} vs {df_b.shape}"


# ===========================================================================
# 18. game_rosters column-width regression + nhl_schedule None-guard
# ===========================================================================
#
# Regression coverage for four previously-broken ESPN wrappers (surfaced by
# the autodoc live-capture on the 0.0.55 branch):
#
#   * espn_{mbb,wbb,nfl}_game_rosters raised polars ShapeError
#     ("16 column names provided for a DataFrame of width 18") because the
#     per-team ESPN payload gained top-level reference fields (awards_$ref,
#     coaches_$ref) for some leagues/games, breaking the positional column
#     rename in helper_<lg>_team_items. The fix renames by source key via
#     sportsdataverse.dl_utils.normalize_team_roster_columns, so column
#     drift is survivable.
#   * espn_nhl_schedule() with default args raised
#     "'NoneType' object has no attribute 'get'" because the NHL variant of
#     __extract_home_away mutated the event in place but (unlike the 6 other
#     leagues) lacked a `return event`, so `event = __extract_home_away(...)`
#     reassigned event to None before the second call.
#
# These tests pin both fixes and guard against regressing the league
# variants that were already working (cfb / nba / wnba / nhl rosters).


@pytest.mark.parametrize(
    "league,game_id",
    [
        # Previously broken (width-18 team payload):
        ("mbb", 401746082),  # 2025 NCAA M championship (Florida @ Houston)
        ("wbb", 401746075),  # 2025 NCAA W championship (UConn @ South Carolina)
        ("nfl", 401671789),  # completed 2024 NFL game
        # Must NOT regress (already working before the fix):
        ("cfb", 401628334),
        ("nba", 401585183),
        ("wnba", 401726992),
        ("nhl", 401559395),  # 2023 Stanley Cup Final
    ],
)
def test_espn_game_rosters_returns_nonempty_frame(league, game_id):
    """Every league's espn_<lg>_game_rosters must return a DataFrame with
    >0 columns (and, for these real completed games, >0 rows). Covers the
    mbb/wbb/nfl ShapeError fix and pins the working leagues against
    regression from the shared normalize_team_roster_columns change."""
    import polars as pl

    module = __import__(f"sportsdataverse.{league}", fromlist=[f"espn_{league}_game_rosters"])
    wrapper = getattr(module, f"espn_{league}_game_rosters")

    df = wrapper(game_id=game_id)
    assert isinstance(df, pl.DataFrame), f"{league}: expected polars DataFrame, got {type(df)}"
    assert df.width > 0, f"{league}: expected >0 columns, got width {df.width}"
    assert df.height > 0, f"{league}: expected >0 roster rows for completed game {game_id}"
    # Canonical team identity column survives the rename-by-key path.
    assert "team_id" in df.columns, f"{league}: missing team_id after normalize_team_roster_columns"


def test_espn_nhl_schedule_default_args_returns_frame():
    """espn_nhl_schedule() with NO args previously raised
    AttributeError ('NoneType' object has no attribute 'get') because the
    NHL __extract_home_away helper returned None. It must now return a
    valid (possibly empty) DataFrame."""
    import polars as pl

    from sportsdataverse.nhl import espn_nhl_schedule

    df = espn_nhl_schedule()
    assert isinstance(df, pl.DataFrame), f"expected polars DataFrame, got {type(df)}"
    # Today's slate may legitimately be empty (off-day); a slate with games carries its ids.
    assert df.height == 0 or {"game_id", "home_id", "away_id"} <= set(df.columns), df.columns


def test_espn_nhl_schedule_known_date_returns_games():
    """A known game date (2023 Stanley Cup Final) must return a populated
    schedule frame with the game_id column."""
    import polars as pl

    from sportsdataverse.nhl import espn_nhl_schedule

    df = espn_nhl_schedule(dates=20230613)
    assert isinstance(df, pl.DataFrame)
    assert df.height > 0, "expected >=1 NHL game on 2023-06-13 (Stanley Cup Final)"
    assert "game_id" in df.columns, "schedule frame missing game_id column"


def test_espn_mch_teams_site_returns_many_teams():
    from sportsdataverse.hockey.mch.mch_espn_ext import espn_mch_teams_site

    payload = espn_mch_teams_site(return_parsed=False)
    teams = payload.get("sports", [{}])[0].get("leagues", [{}])[0].get("teams") or []
    assert len(teams) >= 40, f"expected >=40 NCAA M hockey teams, got {len(teams)}"


def test_espn_wch_scoreboard_answers():
    from sportsdataverse.hockey.wch.wch_espn_ext import espn_wch_scoreboard

    payload = espn_wch_scoreboard(return_parsed=False)
    assert isinstance(payload, dict) and "leagues" in payload


def test_espn_college_baseball_teams_site_returns_many_teams():
    from sportsdataverse.baseball.college_baseball.college_baseball_espn_ext import espn_college_baseball_teams_site

    payload = espn_college_baseball_teams_site(return_parsed=False)
    teams = payload.get("sports", [{}])[0].get("leagues", [{}])[0].get("teams") or []
    assert len(teams) >= 100, f"expected >=100 NCAA baseball teams, got {len(teams)}"


def test_espn_college_softball_scoreboard_answers():
    from sportsdataverse.baseball.college_softball.college_softball_espn_ext import espn_college_softball_scoreboard

    payload = espn_college_softball_scoreboard(return_parsed=False)
    assert isinstance(payload, dict) and "leagues" in payload


def test_espn_cfl_teams_site_returns_teams():
    from sportsdataverse.football.cfl.cfl_espn_ext import espn_cfl_teams_site

    payload = espn_cfl_teams_site(return_parsed=False)
    teams = payload.get("sports", [{}])[0].get("leagues", [{}])[0].get("teams") or []
    assert len(teams) >= 8, f"expected >=8 CFL teams, got {len(teams)}"


def test_espn_ufl_scoreboard_answers():
    from sportsdataverse.football.ufl.ufl_espn_ext import espn_ufl_scoreboard

    payload = espn_ufl_scoreboard(return_parsed=False)
    assert isinstance(payload, dict) and "leagues" in payload


def test_espn_nbagl_teams_and_standings_parse():
    from sportsdataverse.nbagl import espn_nbagl_standings, espn_nbagl_teams_site

    teams = espn_nbagl_teams_site()
    assert teams.height >= 25, f"expected >=25 G League teams, got {teams.height}"
    standings = espn_nbagl_standings(season=2026)
    assert standings.height >= 25 and {"team_id", "wins", "losses"} <= set(standings.columns)


def test_espn_soccer_scoreboard_param_league_answers():
    from sportsdataverse.soccer.soccer_espn_ext import espn_soccer_scoreboard

    # league is a runtime arg; raw Dict via return_parsed=False
    payload = espn_soccer_scoreboard(league="eng.1", return_parsed=False)
    assert isinstance(payload, dict) and "leagues" in payload


def test_espn_soccer_teams_param_league_answers():
    from sportsdataverse.soccer.soccer_espn_ext import espn_soccer_teams_site

    payload = espn_soccer_teams_site(league="eng.1", return_parsed=False)
    teams = payload.get("sports", [{}])[0].get("leagues", [{}])[0].get("teams") or []
    assert len(teams) >= 18, f"expected >=18 EPL teams, got {len(teams)}"


def test_espn_epl_alias_scoreboard_answers():
    from sportsdataverse.soccer.epl.epl_espn_ext import espn_epl_scoreboard

    # fixed-league alias: NO league arg
    payload = espn_epl_scoreboard(return_parsed=False)
    assert isinstance(payload, dict) and "leagues" in payload


def test_espn_cricket_scoreboard_param_league_answers():
    from sportsdataverse.cricket.cricket_espn_ext import espn_cricket_scoreboard

    # a broadly-available cricket league slug; raw Dict
    payload = espn_cricket_scoreboard(league="8048", return_parsed=False)  # 8048 = IPL on ESPN
    assert [lg.get("id") for lg in payload["leagues"]] == ["8048"]


def test_espn_soccer_scoreboard_parsed_is_dataframe():
    import polars as pl
    from sportsdataverse.soccer.soccer_espn_ext import espn_soccer_scoreboard

    df = espn_soccer_scoreboard(league="eng.1")  # return_parsed=True default -> soccer matches frame
    assert isinstance(df, pl.DataFrame)
    assert {"home_team", "away_team"} <= set(df.columns)


def test_espn_soccer_standings_parsed_table():
    import polars as pl
    from sportsdataverse.soccer.soccer_espn_ext import espn_soccer_standings

    df = espn_soccer_standings(league="eng.1")
    assert isinstance(df, pl.DataFrame) and "group" in df.columns and df.height >= 18


def test_espn_epl_alias_scoreboard_parsed():
    import polars as pl
    from sportsdataverse.soccer.epl.epl_espn_ext import espn_epl_scoreboard

    df = espn_epl_scoreboard()  # fixed-league alias, no league arg, parsed
    assert isinstance(df, pl.DataFrame)
    assert {"home_team", "away_team"} <= set(df.columns)


@pytest.mark.parametrize(
    "prefix, min_teams",
    [
        ("nbl", 8),
        ("fiba", 20),
        ("olympics_mbk", 10),
        ("olympics_wbk", 10),
        ("nbasl_lv", 20),
        ("nbasl_ut", 4),
        ("nbasl_ca", 6),
        ("nbasl_sac", 6),
        ("nbasl_orl", 6),
        ("nbasl_gs", 4),
    ],
)
def test_espn_intl_basketball_teams_site_parse(prefix, min_teams):
    import importlib

    mod = importlib.import_module(f"sportsdataverse.{prefix}")
    teams = getattr(mod, f"espn_{prefix}_teams_site")()
    assert teams.height >= min_teams, f"{prefix}: expected >={min_teams} teams, got {teams.height}"


@pytest.mark.parametrize(
    "league, date, event_id",
    [
        ("pll", "20260801", "401867221"),
        ("mens-college-lacrosse", "20260525", "401870925"),
        ("womens-college-lacrosse", "20260524", "401870993"),
        ("nll", "20260419", "401831713"),
    ],
)
def test_espn_lacrosse_scoreboard_and_summary(league, date, event_id):
    from sportsdataverse.lacrosse import espn_lacrosse_scoreboard, espn_lacrosse_summary

    games = espn_lacrosse_scoreboard(league=league, dates=date)
    assert event_id in games["game_id"].cast(str).to_list()
    summary = espn_lacrosse_summary(league=league, event_id=event_id, return_parsed=False)
    assert summary["header"]["id"] == event_id


@pytest.mark.parametrize("league", ["pll", "nll"])
def test_espn_lacrosse_pro_teams_and_standings(league):
    from sportsdataverse.lacrosse import espn_lacrosse_standings, espn_lacrosse_teams_site

    assert espn_lacrosse_teams_site(league=league).height >= 8
    assert espn_lacrosse_standings(league=league).height >= 8


@pytest.mark.parametrize("league, week", [("mens-college-lacrosse", 17), ("womens-college-lacrosse", 16)])
def test_espn_lacrosse_college_poll_week(league, week):
    # Core v2 lists no college lacrosse weeks; the 2026 poll weeks come from the league rankings.
    from sportsdataverse.lacrosse import espn_lacrosse_season_week_rankings

    page = espn_lacrosse_season_week_rankings(league=league, season=2026, season_type=2, week=week, return_parsed=False)
    assert f"/weeks/{week}/rankings/" in page["items"][0]["$ref"]


@pytest.mark.parametrize("league", ["mens-college-lacrosse", "womens-college-lacrosse"])
def test_espn_lacrosse_college_rankings_and_teams(league):
    import datetime

    from sportsdataverse.lacrosse import espn_lacrosse_rankings, espn_lacrosse_season_teams, espn_lacrosse_teams_core

    assert espn_lacrosse_rankings(league=league, return_parsed=False)["rankings"]
    # Between college seasons (the 2026 season ran January to July) the unscoped core teams list answers count 0
    # until ESPN posts the next season's teams; the latest season-scoped list still carries every team
    # (2026: 77 men's, 133 women's).
    count = espn_lacrosse_teams_core(league=league, return_parsed=False)["count"]
    assert count == 0 or count >= 50  # in season the core list carries every team; between seasons it is empty
    year = datetime.date.today().year
    for season in (year, year - 1):
        count = count or espn_lacrosse_season_teams(league=league, season=season, return_parsed=False)["count"]
    assert count >= 50


@pytest.mark.parametrize(
    "league, event_id, min_players",
    [
        ("pga", "401811941", 80),  # 2026 Masters
        ("lpga", "401835177", 50),  # 2026 CME Group Tour Championship
        ("liv", "401807532", 50),  # 2026 LIV Golf Riyadh
        ("champions-tour", "401832050", 30),  # 2026 Charles Schwab Cup Championship
    ],
)
def test_espn_golf_leaderboard_field(league, event_id, min_players):
    import polars as pl
    from sportsdataverse.golf import espn_golf_leaderboard

    df = espn_golf_leaderboard(league=league, event_id=event_id)
    assert df.height >= min_players
    assert df.schema["player_id"] == pl.Int64
    assert df["event_id"].unique().to_list() == [int(event_id)]
    assert df["position"].null_count() < df.height


@pytest.mark.parametrize(
    "league",
    [
        "pga",
        "lpga",
        "liv",
        "eur",
        "champions-tour",
        "ntw",
        "tgl",
        "wtgl",
        "mens-olympics-golf",
        "womens-olympics-golf",
    ],
)
def test_espn_golf_scoreboard_answers(league):
    import datetime

    from sportsdataverse.golf import espn_golf_scoreboard

    payload = espn_golf_scoreboard(league=league, return_parsed=False)
    if payload["events"]:
        return
    assert league in ("tgl", "wtgl"), f"{league}: no events on the default scoreboard"
    # TGL and WTGL play short seasons (WTGL 2026: 10 matches, November 8 to December 15) and the default board is the
    # current week, so it is empty once the season is over. That is right only if the season's own list, which must
    # still answer, has no match in the current calendar week.
    now = datetime.datetime.now(datetime.timezone.utc)
    stamp = now.strftime("%Y-%m-%dT%H:%MZ")  # ESPN's own format, so the strings compare in time order
    season = []
    for year in (now.year, now.year - 1):
        season += espn_golf_scoreboard(league=league, dates=year, return_parsed=False)["events"]
    assert season, f"{league}: the default scoreboard and the last two years are all empty"
    weeks = [week for phase in payload["leagues"][0]["calendar"] for week in phase["entries"]]
    assert weeks, f"{league}: no calendar to check the empty scoreboard against"
    current = [week for week in weeks if week["startDate"] <= stamp <= week["endDate"]]
    missing = [e["name"] for week in current for e in season if week["startDate"] <= e["date"] <= week["endDate"]]
    assert not missing, f"{league}: the default scoreboard is empty in a week with matches: {missing}"


@pytest.mark.parametrize("league, min_teams", [("tgl", 6), ("wtgl", 5)])
def test_espn_golf_team_format_teams_and_standings(league, min_teams):
    # TGL / WTGL are team match play: the team surface answers only for them.
    import datetime

    from sportsdataverse.golf import espn_golf_scoreboard, espn_golf_standings, espn_golf_teams_site

    assert espn_golf_teams_site(league=league).height >= min_teams
    standings = espn_golf_standings(league=league)
    if standings.height >= min_teams:
        return
    # ESPN adds a team to a season's table once it has played, so an opening week holds fewer (TGL, 2026-12-27: 2 teams
    # after the first match, 4 after the second). Then the season's own matches say who must be in the table, with a
    # day for ESPN to add them, and last season's table must be whole.
    season = espn_golf_scoreboard(league=league, return_parsed=False)["leagues"][0]["season"]["year"]
    now = datetime.datetime.now(datetime.timezone.utc)
    settled = (now - datetime.timedelta(days=1)).strftime("%Y-%m-%dT%H:%MZ")  # ESPN's own format compares as text
    begun, due = set(), set()
    for year in (season - 1, season):  # a season's matches run from December to March
        for event in espn_golf_scoreboard(league=league, dates=year, return_parsed=False)["events"]:
            if event["season"]["year"] != season or event["status"]["type"]["state"] == "pre":
                continue
            teams = {int(side["id"]) for side in event["competitions"][0]["competitors"]}
            begun |= teams
            due |= teams if event["date"] < settled and event["status"]["type"]["completed"] else set()
    listed = set(standings["team_id"].to_list())
    assert listed <= begun, f"{league}: teams in the {season} table that have not played: {listed - begun}"
    assert due <= listed, f"{league}: teams that have played but are not in the {season} table: {due - listed}"
    assert len(due) < min_teams, f"{league}: every team has played, but the {season} table is short"
    assert espn_golf_standings(league=league, season=season - 1).height >= min_teams


@pytest.mark.parametrize("league, ranking_id", [("atp", 1), ("wta", 2)])
def test_espn_tennis_tour_answers(league, ranking_id):
    import polars as pl

    from sportsdataverse.tennis import (
        espn_tennis_rankings,
        espn_tennis_scoreboard,
        espn_tennis_season_week_ranking,
        espn_tennis_tourschedule,
    )

    ranking = espn_tennis_rankings(league=league)
    assert ranking.height >= 100
    assert ranking["ranking_id"].unique().to_list() == [ranking_id]
    week = espn_tennis_season_week_ranking(league=league, season=2026, season_type=2, week=51, ranking_id=ranking_id)
    assert week.height >= 100
    calendar = espn_tennis_tourschedule(league=league, season=2026)
    assert calendar.height >= 40
    assert calendar["season"].unique().to_list() == [2026]
    # A day returns every tournament under way, a range only those that start or end inside it (documented).
    day, week_two = (espn_tennis_scoreboard(league=league, dates=d) for d in ("20260907", "20260907-20260913"))
    assert day.filter(pl.col("event_id") == "189-2026").height > 0  # US Open, Aug 24 to Sep 13
    assert week_two.filter(pl.col("event_id") == "189-2026").height == 0


#: league-parameterized families whose every Quick start was probed against ESPN (2026-12-22)
_EXAMPLE_FAMILIES = [
    "australian_football",
    "field_hockey",
    "mma",
    "racing",
    "rugby",
    "rugby_league",
    "tennis",
    "volleyball",
    "water_polo",
]


def _family_examples() -> list[tuple[str, str, str]]:
    import importlib
    import inspect
    import re

    out = []
    for family in _EXAMPLE_FAMILIES:
        ext = importlib.import_module(f"sportsdataverse.{family}.{family}_espn_ext")
        for name, fn in inspect.getmembers(ext, inspect.isfunction):
            if name.startswith(f"espn_{family}_"):
                call = re.search(rf"Quick start::\s+(espn_{family}_\w+\(.*\))", fn.__doc__ or "")
                assert call, f"{name} has no Quick start example"
                out.append((family, name, call.group(1)))
    return out


@pytest.mark.filterwarnings("ignore:ESPN returned page 1 of:UserWarning")  # paging: test_espn_<family>_parsers.py
@pytest.mark.parametrize(("family", "name", "call"), _family_examples())
def test_espn_family_docstring_example_answers(family, name, call):
    # Every Quick start must run as written against ESPN and parse to rows.
    import ast
    import importlib

    ext = importlib.import_module(f"sportsdataverse.{family}.{family}_espn_ext")
    node = ast.parse(call, mode="eval").body
    df = getattr(ext, name)(**{k.arg: ast.literal_eval(k.value) for k in node.keywords})
    if isinstance(df, dict):  # summary: one frame per section
        assert any(frame.height for frame in df.values()), f"{call} came back empty"
    else:
        assert df.height > 0, f"{call} came back empty"


def _lacrosse_examples() -> list[tuple[str, str]]:
    import inspect
    import re

    from sportsdataverse.lacrosse import lacrosse_espn_ext as ext

    out = []
    for name, fn in inspect.getmembers(ext, inspect.isfunction):
        if name.startswith("espn_lacrosse_"):
            call = re.search(r"Quick start::\s+(espn_lacrosse_\w+\(.*\))", fn.__doc__ or "")
            assert call, f"{name} has no Quick start example"
            out.append((name, call.group(1)))
    return out


@pytest.mark.parametrize(("name", "call"), _lacrosse_examples())
def test_espn_lacrosse_docstring_example_answers(name, call):
    # Every espn_lacrosse_* Quick start must run as written against ESPN and come back with data:
    # the examples carry real per-league ids (codegen league_example_args, probed 2026-11-25).
    import ast

    from sportsdataverse.lacrosse import lacrosse_espn_ext as ext

    node = ast.parse(call, mode="eval").body
    kwargs = {k.arg: ast.literal_eval(k.value) for k in node.keywords}
    raw = getattr(ext, name)(return_parsed=False, **kwargs)
    assert raw, f"{call} came back empty"
    for key in ("count", "events"):  # a list page or a scoreboard: empty is a wrong id or date
        if isinstance(raw, dict) and key in raw:
            assert raw[key], f"{call} has no {key}"
