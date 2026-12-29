"""Pitch release checks against archived MLB games and selected release rows."""

import gzip
import json
import sys
from pathlib import Path

import polars as pl
import pytest

from tools.validation.mlb_pitch_release import ABS, KEYS, _compare, _source, audit, main

TESTS = Path(__file__).parents[1]
API = TESTS / "fixtures/mlb_api"
RAW = TESTS / "contracts/fixtures/raw_captures/single/mlb_statsapi_824445.json.gz"


def _capture():
    """Project the recorded pitch fields directly. The team totals and box are independent."""
    feed = json.loads(gzip.decompress(RAW.read_bytes()))
    rows = []
    for play in feed["liveData"]["plays"]["allPlays"]:
        for event in play["playEvents"]:
            if event["isPitch"]:
                review = event.get("reviewDetails", {})
                rows.append(
                    (
                        feed["gamePk"],
                        play["atBatIndex"],
                        event["pitchNumber"],
                        event["details"]["call"]["code"],
                        review.get("challengeTeamId"),
                        review.get("player", {}).get("id"),
                        review.get("isOverturned"),
                    )
                )
    pitches = pl.DataFrame(rows, schema=KEYS + ["call_code", *ABS], orient="row", infer_schema_length=None)
    return feed, pitches.with_columns(is_placeholder=False)


def test_independent_release_and_source_agree_on_40_pitches():
    feed = json.loads((API / "feed_plays_716390.json").read_bytes())
    actual = pl.read_parquet(API / "release_pitches_716390.parquet")
    expected, _, _ = _source(feed["liveData"]["plays"]["allPlays"])
    assert len(expected) == actual.height == 40
    assert _compare(actual, expected) == {"missing": [], "extra": [], "changed": []}
    assert audit(actual, 2023, [])["challenges"] is None


def test_historical_placeholders_remain_visible_and_separate():
    rows = pl.read_parquet(TESTS / "fixtures/chain_maps/mlb_made_up_pitches.parquet")
    report = audit(rows, 1999, [])
    assert (report["rows"], report["placeholders"], report["unflagged"]) == (459, 129, 330)
    with pytest.raises(ValueError, match="placeholder"):
        audit(rows, 2000, [])
    with pytest.raises(ValueError, match="placeholder"):
        audit(rows.with_columns(is_placeholder=pl.lit(None, dtype=pl.Boolean)), 1999, [])


def test_bad_pitch_keys_and_partial_decisions_fail_closed():
    _, pitches = _capture()
    with pytest.raises(ValueError, match="Duplicate"):
        audit(pl.concat([pitches, pitches.head(1)]), 2026, [])
    with pytest.raises(ValueError, match="pitch_number"):
        audit(pitches.with_columns(pitch_number=pl.col("pitch_number") / 2), 2026, [])
    with pytest.raises(ValueError, match="challenge columns"):
        audit(pitches.drop(ABS), 2026, [])
    with pytest.raises(ValueError, match="Partial"):
        audit(pitches.with_columns(pl.lit(None, dtype=pl.Boolean).alias(ABS[2])), 2026, [])


def test_source_pitch_totals_exclude_pickoffs_and_stepoffs():
    feed, pitches = _capture()
    report = audit(pitches, 2026, [feed])
    assert report["rows"] == 250 and report["challenges"] == 1
    assert report["checked_games"][824445] == {"missing": [], "extra": [], "changed": []}
    missing = pitches.filter(pl.col(ABS[0]).is_null())
    assert audit(missing, 2026, [feed])["checked_games"][824445]["missing"] == [(31, 2)]
    reversed_call = pitches.with_columns(~pl.col(ABS[2]))
    assert audit(reversed_call, 2026, [feed])["checked_games"][824445]["changed"] == [(31, 2)]


def test_incomplete_source_cannot_confirm_published_counts():
    feed, pitches = _capture()
    feed["liveData"]["boxscore"]["teams"]["away"]["teamStats"]["pitching"]["numberOfPitches"] -= 1
    assert "away pitch total" in audit(pitches, 2026, [feed])["checked_games"][824445]["invalid_source"]
    feed, pitches = _capture()
    feed["gameData"]["absChallenges"]["away"]["usedSuccessful"] = 0
    assert "challenge counts" in audit(pitches, 2026, [feed])["checked_games"][824445]["invalid_source"]
    feed["liveData"]["plays"]["allPlays"].pop(1)
    assert "partial" in audit(pitches, 2026, [feed])["checked_games"][824445]["invalid_source"]


def test_blank_calls_and_swapped_boxes_are_unverified():
    feed, pitches = _capture()
    assert audit(pitches.with_columns(call_code=pl.lit(" ")), 2026, [])["missing_calls"] == pitches.height
    with pytest.raises(ValueError, match="call type"):
        audit(pitches.with_columns(call_code=1), 2026, [])
    teams = feed["liveData"]["boxscore"]["teams"]
    teams["home"]["team"]["id"] = teams["away"]["team"]["id"]
    assert "box team mismatch" in audit(pitches, 2026, [feed])["checked_games"][824445]["invalid_source"]


def test_unreadable_capture_does_not_hide_a_verified_game(tmp_path, monkeypatch, capsys):
    _, pitches = _capture()
    path, broken = tmp_path / "pitches.parquet", tmp_path / "truncated.json.gz"
    pitches.write_parquet(path)
    broken.write_bytes(RAW.read_bytes()[:15])
    monkeypatch.setattr(sys, "argv", ["mlb_pitch_release", "2026", str(path), str(broken), str(RAW)])
    assert main() == 1
    result = json.loads(capsys.readouterr().out)
    assert result["invalid_files"][0]["file"] == broken.name
    assert result["checked_games"]["824445"] == {"missing": [], "extra": [], "changed": []}
