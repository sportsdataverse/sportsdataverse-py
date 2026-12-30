"""Recorded basketball replays for missing, repeated and conflicting identifiers."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest
from bs4 import BeautifulSoup

from sportsdataverse.mbb import mbb_ncaa_espn_crosswalk as crosswalk
from sportsdataverse.mbb import mbb_ncaa_lineup_aggregation as aggregation
from sportsdataverse.mbb import mbb_ncaa_roster_parser as roster
from sportsdataverse.mbb import mbb_ncaa_scoreboard as scoreboard
from sportsdataverse.mbb import mbb_ncaa_shots as shots
from sportsdataverse.mbb import mbb_ncaa_stats_agg as stats
from sportsdataverse.mbb import mbb_ncaa_strength as strength
from sportsdataverse.mbb import mbb_ncaa_team_ids as team_ids
from sportsdataverse.mbb import mbb_ncaa_tournament as tournament
from sportsdataverse.mbb.torvik_parsers import parse_torvik_game_stats
from tests.mbb._bigballr_oracle import HTML_DIR, load_oracle_pbp
from tests.mbb.test_mbb_ncaa_lineup_aggregation_e2e import _load_and_enrich_one_game
from tests.mbb.test_mbb_ncaa_strength_replay import _captured_teams

FIXTURES = Path(__file__).parents[1] / "fixtures"


def test_wrong_roster_year_stops_before_linking(monkeypatch):
    rows = pl.read_parquet(FIXTURES / "ncaa_espn_player_crosswalk/mbb_2024_ncaa_team_rosters.parquet")
    monkeypatch.setattr(crosswalk, "_ncaa_rosters", lambda *_: rows)
    monkeypatch.setattr(crosswalk, "ncaa_espn_team_crosswalk", lambda *_: pytest.fail("unexpected release read"))
    with pytest.raises(ValueError, match="2025"):
        crosswalk._build_player_crosswalk("mbb", 2025)


def test_repeated_intervals_do_not_double_the_possessions():
    intervals = _load_and_enrich_one_game()
    once = aggregation.lineup_stats_buckets(intervals)
    twice = aggregation.lineup_stats_buckets(intervals + intervals)
    assert sum(bucket["doc_count"] for bucket in twice) == len(intervals)
    for bucket, repeated in zip(once, twice, strict=True):
        for key in ("key", "doc_count", "off_poss", "def_poss", "total_off_pts", "total_def_pts"):
            assert repeated[key] == bucket[key]


def test_roster_number_survives_missing_player_link():
    soup = BeautifulSoup((HTML_DIR / "roster_609554.html").read_text(encoding="utf8"), "html.parser")
    link = soup.select_one('a[href="/players/10809730"]')
    row = link.find_parent("tr")
    assert roster._v1_ncaa_id_finder(row) == "10809730"
    assert roster._v1_number_finder(row) == "2"
    link["href"] = soup.select_one('a[href="/teams/609554"]')["href"]
    assert roster._v1_ncaa_id_finder(row) is None
    assert roster._v1_number_finder(row) == "2"


def test_scoreboard_rejects_a_replayed_contest_link():
    html = (HTML_DIR / "scoreboard_18703_11-11-2025.html").read_text(encoding="utf8")
    games = scoreboard.parse_ncaa_bb_scoreboard(html, "11/11/2025", season_id=18703)
    assert games["game_id"].n_unique() == games.height == 82
    first, second = games["game_id"][:2]
    repeated = html.replace(f"/contests/{second}/", f"/contests/{first}/")
    with pytest.raises(ValueError, match="repeats a contest"):
        scoreboard.parse_ncaa_bb_scoreboard(repeated, "11/11/2025", season_id=18703)


def test_missing_shot_flag_cannot_turn_into_a_miss():
    html = (HTML_DIR / "box_6470186.html").read_text(encoding="utf8")
    call = shots._ADD_SHOT_RE.findall(html)[0]
    parsed = shots.parse_ncaa_bb_shots(html, "6470186")
    parts = call.split(", ")
    parts[3] = ""
    partial = shots.parse_ncaa_bb_shots(html.replace(call, ", ".join(parts), 1), "6470186")
    assert partial["shot_result"][0] is None
    assert parsed["shot_result"][0] in ("made", "missed")
    assert partial.drop("shot_result").equals(parsed.drop("shot_result"))
    assert partial.slice(1).equals(parsed.slice(1))


def test_a_duplicate_slot_cannot_double_a_players_minutes():
    pbp = load_oracle_pbp("mbb")
    play = pbp.filter((pl.col("event_length") > 0) & pl.col("home_1").is_not_null()).head(1)
    player = play["home_1"].item()
    one = stats._get_mins(play).filter(pl.col("player") == player)
    duplicate = play.with_columns(pl.col("home_1").alias("home_2"))
    assert one["mins"].item() > 0
    assert stats._get_mins(duplicate).filter(pl.col("player") == player).equals(one)
    assert stats._get_mins(play.clear()).is_empty()


def test_missing_opponent_history_does_not_reduce_the_average():
    teams = _captured_teams()
    by_name = {team["team_name"]: team for team in teams}
    team = next(team for team in teams if len({g["oppo_name"] for g in team["opponents"]}) >= 2)
    missing = team["opponents"][0]["oppo_name"]
    incomplete = {**by_name, missing: {"team_name": missing}}
    available = {name: row for name, row in by_name.items() if name != missing}
    expected = strength.compute_opponent_strengths(team, available, ["efg"], {})
    assert expected["efg"]["avg_opp_def"] > 0
    assert strength.compute_opponent_strengths(team, incomplete, ["efg"], {}) == expected


def test_repeated_provider_keys_resolve_to_a_single_id(monkeypatch):
    teams = team_ids.ncaa_mbb_team_ids()
    illinois = teams.filter((pl.col("season") == "2025-26") & (pl.col("team") == "Illinois"))
    repeated = pl.concat([illinois, illinois])
    monkeypatch.setattr(team_ids, "_ncaa_bb_team_ids", lambda _: repeated)
    assert team_ids.resolve_ncaa_team_id("illinois", "2025-26") == 609554
    # A partial release may carry a name with no provider key.
    repeated = repeated.with_columns(pl.lit(None, dtype=teams.schema["id"]).alias("id"))
    assert team_ids.resolve_ncaa_team_id("Illinois", "2025-26") is None


def test_2024_first_four_teams_only_enter_through_their_own_slot():
    field = pl.read_parquet(FIXTURES / "mbb_prediction/ncaa_tourney_2024.parquet")
    opening = field.filter(pl.col("notes_headline").str.contains("First Four"))
    pairs = [list(map(int, group["team_id"])) for group in opening.partition_by("game_id")]
    direct = set(field["team_id"]) - set(opening["team_id"])
    units = [[int(team)] for team in sorted(direct)] + pairs
    slots, entrants = tournament._bracket_slots(units)
    assert len(entrants) == 8 and (slots < 0).sum() == 4
    assert set(entrants).isdisjoint(slots)
    with pytest.raises(ValueError, match="exactly one slot"):
        tournament._bracket_slots([[pairs[0][0]], *units[1:]])


def test_ragged_torvik_rows_leave_adjacent_metrics_intact():
    rows = json.loads((FIXTURES / "torvik/2025_getgamestats_head.json").read_text(encoding="utf8"))
    baseline = parse_torvik_game_stats(rows)
    partial = parse_torvik_game_stats([rows[0][:9], *rows[1:]])
    assert partial.schema == baseline.schema
    assert partial.select("team", "opp", "adj_oe", "adj_de").equals(baseline.select("team", "opp", "adj_oe", "adj_de"))
    assert partial["oe"][0] is None
    assert partial.slice(1).equals(baseline.slice(1))
    # The nested stats record is normally serialized into a scalar cell.
    rows[0][29] = json.loads(rows[0][29])
    nested = parse_torvik_game_stats(rows)
    assert nested["game_stats"][0] is None
    assert nested.drop("game_stats").equals(baseline.drop("game_stats"))
