"""Replay WBB summaries, team statistics and roster captures entirely offline."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl

from sportsdataverse.wbb import wbb_team_roster
from sportsdataverse.wbb.wbb_pbp import helper_wbb_pbp
from sportsdataverse.wbb.wbb_play_by_play import _play_records, helper_wbb_play_by_play
from sportsdataverse.wbb.wbb_shots_adapter import CANONICAL_SHOT_SCHEMA, espn_shots_to_canonical
from sportsdataverse.wbb.wbb_team_stats import _parse_category

TESTS = Path(__file__).resolve().parents[1]
FIX = TESTS / "fixtures"


def _summary():
    with gzip.open(TESTS / "basketball/fixtures/ncaa_parity/espn_wbb_401906979.json.gz") as stream:
        return json.load(stream)


def test_partial_summary_keeps_the_game_and_play_keys():
    raw = _summary()
    for section in ("article", "leaders", "standings", "videos"):
        raw.pop(section)
    competition = raw["header"]["competitions"][0]
    del competition["playByPlaySource"], competition["boxscoreSource"]
    ids = [int(p["id"]) for p in raw["plays"]]
    game = helper_wbb_pbp("401906979", raw)
    assert game["gameId"] == 401906979
    assert game["playByPlaySource"] is None
    assert [p["id"] for p in game["plays"]] == ids


def test_tied_clocks_keep_source_order_and_nested_participants_intact():
    raw = _summary()
    original = raw["plays"]
    ticks = [(p["period"]["number"], p["clock"]["displayValue"]) for p in original]
    assert len(set(ticks)) < len(ticks)
    records = _play_records(original, raw["pickcenter"])
    assert [row["id"] for row in records] == [row["id"] for row in original]
    assert original == _summary()["plays"]


def test_missing_coordinates_cannot_become_court_origin_shots():
    frame = helper_wbb_play_by_play(helper_wbb_pbp(401906979, _summary()))
    shots = frame.filter(pl.col("shooting_play"), pl.col("score_value").is_in([2, 3]))
    assert shots.height > 80
    located = espn_shots_to_canonical(shots, league="womens", season=2027)
    assert located.height > 80
    partial = shots.with_columns(pl.lit(None, dtype=shots.schema["coordinate_y_raw"]).alias("coordinate_y_raw"))
    unknown = espn_shots_to_canonical(partial, league="womens", season=2027)
    assert unknown.is_empty() and dict(unknown.schema) == CANONICAL_SHOT_SCHEMA


def test_mixed_roster_entries_keep_jerseys_with_their_athletes(monkeypatch):
    capture = json.loads((FIX / "espn/team_roster_wbb.json").read_text(encoding="utf-8"))
    players = capture["athletes"]
    expected = [(player["id"], player["jersey"]) for player in players]
    capture["athletes"] = [{"items": players[:4]}, *players[4:]]
    monkeypatch.setattr(wbb_team_roster, "_download_json", lambda *args, **kwargs: capture)
    roster = wbb_team_roster.espn_wbb_team_roster(41, season=2026)
    assert roster.select("athlete_id", "jersey").rows() == expected
    assert roster.select("team_id", "season").unique().rows() == [(41, 2026)]


def test_missing_and_zero_team_statistics_remain_distinct():
    with gzip.open(FIX / "season_producers/wbb_team_stats_2026_52.json.gz") as stream:
        categories = json.load(stream)["results"]["stats"]["categories"]
    category = next(c for c in categories if c["name"] == "general")
    stat = next(s for s in category["stats"] if s["name"] == "gamesStarted")
    _, frame = _parse_category(category, 0, 52, 2026)
    assert frame.filter(pl.col("stat_name") == stat["displayName"])["value"].item() == 0.0
    del stat["value"]
    _, incomplete = _parse_category(category, 0, 52, 2026)
    assert frame.drop("value").equals(incomplete.drop("value"))
    assert incomplete.filter(pl.col("stat_name") == stat["displayName"])["value"].item() is None
