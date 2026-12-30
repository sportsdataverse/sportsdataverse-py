"""NCAA table-only captures, stripped of page scripts and CSRF metadata.

* ncaa-mbb-hoops-raw ac080a5cab87, mbb/schedules/html/{season}/{id}.html
  for Santa Clara (2021, 505470) and Siena (2027, 627223).
* ncaa-wbb-hoops-raw 95b9cfdfdc55, wbb/schedules/html/{season}/{id}.html
  for McNeese (2010, 52298) and Iowa State (2019, 451681).
* ncaa-wbb-hoops-raw 93f90d59ea18, wbb/raw/2019/1625523.json.gz,
  pages.play_by_play, the opposing Harris players from test_ncaa_player_teams.

The schedule captures retain the Attendance table and the game capture
retains all seven tables, in source order. IDs in the schedule checks
come from the links in the captured rows.
"""

import gzip

import polars as pl

from sportsdataverse.mbb.mbb_ncaa_game_pbp import parse_ncaa_bb_game_pbp
from sportsdataverse.mbb.mbb_ncaa_schedule import parse_ncaa_bb_team_schedule
from sportsdataverse.wbb.wbb_ncaa_stats_agg import ncaa_wbb_player_stats
from tests.mbb._bigballr_oracle import HTML_DIR


def _html(page: str) -> str:
    return gzip.decompress((HTML_DIR / f"{page}.html.gz").read_bytes()).decode()


def test_postponed_and_canceled_games_do_not_consume_contest_ids():
    schedule = parse_ncaa_bb_team_schedule(_html("team_505470"), 505470)
    assert schedule.height == 37
    assert schedule["detail"].to_list().count("Canceled") == 11
    assert schedule["detail"].to_list().count("Ppd") == 6
    missing = schedule["detail"].is_not_null()
    for col in ("game_id", "box_id", "home_score", "away_score"):
        assert schedule[col].is_null().equals(missing)
    assert schedule.tail(1).row(0) == (
        "03/06/2021",
        "Santa Clara",
        70,
        "Pepperdine",
        78,
        "2054478",
        "2054478",
        True,
        None,
        0,
    )


def test_an_opponent_is_the_school_its_link_names():
    """Read by its start, Texas Col. was Texas, and two tournament games went to New Mexico and Missouri."""
    mcneese = parse_ncaa_bb_team_schedule(_html("team_52298"), 52298, league="wbb")
    assert mcneese.height == 29
    away = dict(mcneese.select("game_id", "away").iter_rows())
    assert away["1343510"] == "Texas Col."  # no NCAA member, so no link
    assert "Texas" not in away.values()
    iowa_state = parse_ncaa_bb_team_schedule(_html("team_451681"), 451681, league="wbb")
    tournament = iowa_state.tail(2)
    assert tournament["away"].to_list() == ["New Mexico St.", "Missouri St."]
    assert iowa_state["is_neutral"].sum() == 4


def test_unplayed_schedule_retains_dates_with_no_contest_links():
    schedule = parse_ncaa_bb_team_schedule(_html("team_627223"), 627223)
    assert schedule.height == 32
    assert schedule.head(1).row(0) == (
        "11/02/2026 08:00 PM",
        "Bryant",
        None,
        "Siena",
        None,
        None,
        None,
        False,
        None,
        None,
    )
    for col in ("game_id", "box_id", "home_score", "away_score", "attendance"):
        assert schedule[col].null_count() == schedule.height


def test_opposing_players_with_the_same_feed_name_keep_separate_credits():
    pbp = parse_ncaa_bb_game_pbp(_html("pbp_1625523"), "1625523", period_model=(4, 600, 300))
    assert pbp.height == 560
    harris = pbp.filter(pl.col("player_1") == "AKIA.HARRIS")
    assert set(harris["event_team"]) == {"Tennessee St.", "Tennessee Tech"}
    assert harris.head(3).select("event_team", "event_type", "game_seconds").rows() == [
        ("Tennessee Tech", "Two Point Jumper", 9),
        ("Tennessee Tech", "Leaves Game", 142),
        ("Tennessee Tech", "Enters Game", 232),
    ]
    stats = ncaa_wbb_player_stats(pbp, multi_games=True).filter(pl.col("player") == "AKIA.HARRIS")
    assert stats.select("team", "pts", "ast").sort("team").rows() == [
        ("Tennessee St.", 0, 0),
        ("Tennessee Tech", 11, 2),
    ]
