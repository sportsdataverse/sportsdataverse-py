"""Offline WNBA boundary checks, including the shared basketball transport formats."""

from __future__ import annotations

import gzip
import inspect
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse import _common_espn_player_stats as core
from sportsdataverse.nba import nba_officiating
from sportsdataverse.wnba import wnba_officiating
from sportsdataverse.wnba.wnba_clutch import wnba_team_clutch
from sportsdataverse.wnba.wnba_crosswalk import _assemble_schedule_crosswalk
from sportsdataverse.wnba.wnba_current_impact import _player_records
from sportsdataverse.wnba.wnba_epv import _game_order
from sportsdataverse.wnba.wnba_game_officials import helper_wnba_officials
from sportsdataverse.wnba.wnba_pbp import helper_wnba_game_data, helper_wnba_pickcenter
from sportsdataverse.wnba.wnba_player_stats import espn_wnba_player_stats
from sportsdataverse.wnba.wnba_shot_value import score_shot_xpoints
from sportsdataverse.wnba.wnba_stats import wnba_stats_leaguedashteamclutch
from sportsdataverse.wnba.wnba_tracking_value import wnba_tracking_reb_oe

ROOT = Path(__file__).parents[1]
FIX = ROOT / "fixtures"


def _summary():
    return json.loads(gzip.decompress((ROOT / "basketball/fixtures/parity/espn_wnba_401918310.json.gz").read_bytes()))


def test_clutch_feed_default_window_matches_the_capture():
    params = json.loads((FIX / "wnba_stats/endpoints/leaguedashteamclutch.json").read_bytes())["parameters"]
    signature = inspect.signature(wnba_stats_leaguedashteamclutch)
    assert wnba_team_clutch.keywords["league_id"] == params["LeagueID"]
    for key, field in (("clutch_time", "ClutchTime"), ("point_diff", "PointDiff"), ("ahead_behind", "AheadBehind")):
        assert signature.parameters[key].default == str(params[field])


def test_overlapping_schedules_do_not_multiply_the_final():
    game = pl.read_parquet(FIX / "basketball_release_ids/wnba_schedule_crosswalk_2025.parquet")
    teams = pl.read_parquet(FIX / "basketball_release_ids/wnba_team_crosswalk_2025.parquet")
    overlap = pl.concat([game, game])
    out = _assemble_schedule_crosswalk(overlap, overlap, teams, 2025)
    assert out.select("espn_game_id", "wnba_game_id", "match_method").rows() == [("401820329", "1042500304", "both")]


def test_prior_replay_does_not_reweight_players():
    data = pl.read_parquet(FIX / "wnba_current_impact/wnba_window_priors_2015_slice.parquet")
    assert _player_records(pl.concat([data, data.head(4)]), "prior_date").equals(data)


def test_one_game_cannot_cross_two_epv_dates():
    data = pl.read_parquet(FIX / "bb_epv/wnba_schedule_2025.parquet")
    assert _game_order(pl.concat([data, data])).height == data["game_id"].n_unique()
    dates = data.unique("game_date").head(2)
    with pytest.raises(ValueError, match="one recorded date"):
        _game_order(dates.with_columns(pl.lit(dates["game_id"][0]).alias("game_id")))


def test_unnumbered_crew_members_retain_their_slots():
    summary = _summary()
    crew = helper_wnba_officials(summary, season=2026, game_id="401918310")
    assert crew["official_full_name"].to_list() == [o["fullName"] for o in summary["gameInfo"]["officials"]]
    with pytest.raises(ValueError, match="different game"):
        helper_wnba_officials(summary, season=2026, game_id="401918305")


def test_repeated_assignment_block_counts_four_games_once(monkeypatch):
    payload = json.loads((ROOT / "nba/fixtures/official_nba/referee_assignments_2026-06-13.json").read_bytes())
    expected = nba_officiating.parse_nba_referee_assignments(payload, league="wnba")["officials"]
    payload["wnba"]["Table"]["rows"] *= 2
    monkeypatch.setattr(
        wnba_officiating,
        "nba_referee_assignments",
        lambda *a, **kw: nba_officiating.parse_nba_referee_assignments(payload, league="wnba"),
    )
    actual = wnba_officiating.wnba_referee_assignments("2026-06-13")["officials"]
    assert actual.equals(expected)
    assert actual["game_id"].n_unique() == 4


def test_reversed_competitors_keep_home_and_away():
    summary = _summary()
    teams = summary["header"]["competitions"][0]["competitors"]
    expected = {item["homeAway"]: int(item["team"]["id"]) for item in teams}
    teams.reverse()
    _, init = helper_wnba_game_data(summary, helper_wnba_pickcenter(summary))
    assert {side: init[f"{side}TeamId"] for side in ("home", "away")} == expected
    teams.pop()
    with pytest.raises(ValueError, match="one home"):
        helper_wnba_game_data(summary, init)


def test_shared_core_v2_minutes_are_nullable(monkeypatch):
    # A recorded core-v2 basketball response exercises this shared transport.
    data = json.loads((FIX / "espn/athlete_statistics_core_nba_1966_2024.json").read_bytes())
    monkeypatch.setattr(core, "_player_node", lambda *a, **kw: data)
    monkeypatch.setattr(core, "_safe_json", lambda *a, **kw: None)
    recorded = espn_wnba_player_stats(1966, 2024)
    assert recorded["general_minutes"].item() == 2504.0
    general = next(c for c in data["splits"]["categories"] if c["name"] == "general")
    minutes = next(s for s in general["stats"] if s["name"] == "minutes")
    minutes.pop("value")
    minutes.pop("displayValue", None)
    partial = espn_wnba_player_stats(1966, 2024)
    assert partial.schema == recorded.schema
    assert partial["general_minutes"].item() is None


def test_wnba_zone_scale_rejects_count_columns():
    table = json.loads((FIX / "wnba_stats/endpoints/shotchartdetail.json").read_bytes())["resultSets"][1]
    avgs = pl.DataFrame(table["rowSet"], schema=[h.lower() for h in table["headers"]], orient="row")
    shot = pl.read_parquet(FIX / "bb_shot_zones/wnba_stats_shots_2025.parquet").filter(
        (pl.col("game_id") == "1022500001") & (pl.col("shot_distance") == 51)
    )
    backcourt = avgs.filter(pl.col("shot_zone_range") == "Back Court Shot")
    inputs = shot.select(
        pl.col("shot_value").cast(pl.Utf8).alias("shot_type"),
        (pl.col("shot_result") == "Made").alias("shot_made_flag"),
    ).hstack(backcourt.select("shot_zone_basic", "shot_zone_area", "shot_zone_range"))
    assert score_shot_xpoints(inputs, avgs).select("shot_value", "actual_points", "xpoints").rows() == [(3, 0.0, 0.0)]
    with pytest.raises(ValueError, match="probability"):
        score_shot_xpoints(inputs, avgs.with_columns(pl.col("fgm").alias("fg_pct")))


def test_shared_tracking_format_omits_unrecorded_minutes():
    payload = json.loads((FIX / "nba_stats/tracking/leaguedashptstats_rebounding_2324.json").read_bytes())
    table = payload["resultSets"][0]
    table["rowSet"] = table["rowSet"][:8]
    first = table["rowSet"].pop(0)
    expected = wnba_tracking_reb_oe(2024, by_position=False, _get_fn=lambda **kw: payload)
    first[table["headers"].index("MIN")] = None
    table["rowSet"].append(first)
    actual = wnba_tracking_reb_oe(2024, by_position=False, _get_fn=lambda **kw: payload)
    assert expected.height == 7 and actual.equals(expected)
    assert len(table["rowSet"]) == 8
