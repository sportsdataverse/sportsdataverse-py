"""Check column order and missing cells against the providers' original rows."""

from __future__ import annotations

import polars as pl
from bs4 import BeautifulSoup

from sportsdataverse import _common_espn_parsers as espn
from sportsdataverse import _fox_layout as fox
from sportsdataverse._espn_game_rosters import _NEST, _snake_flattened
from sportsdataverse._html_tables import html_tables
from sportsdataverse.mlb.mlb_api_parsers import parse_mlb_api_boxscore
from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_leaders
from tests.conftest import load_fixture


def test_short_kenpom_table_keeps_gaps_without_headers():
    table = BeautifulSoup(load_fixture("kenpom", "team"), "lxml").find("table", id="player-table")
    body = [row for row in table.find_all("tr") if row.find("td")]
    # Keep one group heading (no weight) and its first player.
    for row in table.find_all("tr"):
        if row not in body[:2]:
            row.decompose()
    rows = html_tables(str(table))["player_table"]
    weight = rows.to_series(3)
    assert weight.dtype == pl.Int64
    assert weight.to_list() == [None, int(body[1].find_all("td")[3].get_text(strip=True))]


def test_roster_collision_keeps_winning_column_in_original_position():
    player = load_fixture("espn_game_rosters/mlb_athletes", "athlete_33804")
    flat = pl.DataFrame(
        {
            f"debut{_NEST}year": [player["debut"]["year"]],
            "fullName": [player["fullName"]],
            "debutYear": [player["debutYear"]],
            "id": [player["id"]],
        }
    )
    row = _snake_flattened(flat)
    assert row.columns == ["full_name", "debut_year", "id"]
    assert row.row(0) == (player["fullName"], player["debutYear"], player["id"])


def test_missing_overview_label_retains_last_stat_by_position():
    payload = load_fixture("espn", "athlete_overview_nba")
    block = payload["statistics"]
    score = block["splits"][0]["stats"][-1]
    assert block["names"][-1] == "avgPoints"
    block["names"].pop()
    result = espn.parse_athlete_overview(payload)
    assert result[f"stat_{len(block['names'])}"].to_list() == [score]


def test_partial_box_keeps_athlete_and_does_not_shift_following_row():
    payload = load_fixture("espn", "summary_nba")
    players = payload["boxscore"]["players"][0]["statistics"][0]["athletes"]
    assert players[0]["stats"] and players[1]["stats"]
    players[0]["stats"].pop()
    parsed = espn.parse_summary_boxscore_player(payload)
    assert parsed["plus_minus"][:2].to_list() == [None, players[1]["stats"][-1]]
    assert parsed["fouls"][:2].to_list() == [players[0]["stats"][-1], players[1]["stats"][-2]]


def test_fox_leaders_preserve_order_with_or_without_team():
    raw = load_fixture("fox", "wnba_team_stats")
    rows = fox.parse_team_stats(raw, 3)
    assert rows and all(list(row)[0] == "team_id" and row["team_id"] == "3" for row in rows)
    assert [(r["category"], r["player"], r["value"]) for r in rows] == [
        (section["title"], leader.get("name"), leader["statValue"])
        for section in raw["leadersSections"]
        for leader in section["leaders"]
    ]
    assert [{k: v for k, v in row.items() if k != "team_id"} for row in rows] == fox.parse_stat_leaders(raw)


def test_nhl_leaders_keep_player_order_and_category():
    raw = load_fixture("nhl_api_web", "skater_leaders_now")
    parsed = parse_nhl_web_leaders(raw)
    assert parsed.select("category", "id").rows() == [
        (category, player["id"]) for category, players in raw.items() for player in players
    ]


def test_mlb_box_keeps_home_and_away_player_order():
    raw = load_fixture("mlb_api", "boxscore_745282")
    parsed = parse_mlb_api_boxscore(raw)
    assert parsed.select("team_side", "person_id").rows() == [
        (side, player["person"]["id"]) for side in ("home", "away") for player in raw["teams"][side]["players"].values()
    ]
