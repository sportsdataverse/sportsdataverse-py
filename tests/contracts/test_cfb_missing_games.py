"""NCAA and ESPN game 401628504, Ohio State vs Iowa.

The CSV preserves every 2024 NCAA drive/play key and projects descriptions
to their character counts. JSON holds the two original team box projections,
drive periods, line scores and ESPN schedule final. No generated plays.
"""

import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation.cfb_missing_games import _compare, _drive_flags

DATA = Path(__file__).parent / "fixtures" / "football_preflight"


def _capture() -> dict:
    capture = json.loads((DATA / "ncaa_401628504.json").read_bytes())
    capture["tables"]["pbp"] = pl.read_csv(
        DATA / "ncaa_401628504.csv", schema_overrides={"contest_id": pl.String}, infer_schema_length=None
    ).to_dicts()
    return capture


def test_both_sources_and_every_drive_match() -> None:
    capture = _capture()
    capture["tables"]["pbp"].reverse()
    result = _compare(**capture)
    assert result["drives"] == 22 and result["plays"] == 172
    assert not result["flags"] and not result["differences"]


def test_missing_drive_cannot_pass_on_matching_finals() -> None:
    capture = _capture()
    tables = capture["tables"]
    tables["pbp"] = [p for p in tables["pbp"] if p["drive_number"] != 1]
    result = _compare(**capture)
    assert result["missing_drives"] == [1]
    assert {"drive_coverage", "box_totals"} <= set(result["flags"])


def test_duplicate_play_and_missing_total() -> None:
    capture = _capture()
    tables = capture["tables"]
    tables["pbp"].append(tables["pbp"][0])
    assert "play_sequence" in _compare(**capture)["flags"]
    tables["team_stats"].pop()
    with pytest.raises(ValueError, match="NCAA totals"):
        _compare(**capture)


def test_team_mismatch_is_not_a_valid_contest() -> None:
    capture = _capture()
    boxes = capture["espn"]["boxscore"]["teams"]
    boxes[0]["team"], boxes[1]["team"] = boxes[1]["team"], boxes[0]["team"]
    assert "espn_identity" in _compare(**capture)["flags"]


def test_invalid_yardage_components_cannot_cancel_out() -> None:
    capture = _capture()
    totals = {r["stat"]: r for r in capture["tables"]["team_stats"] if r["period"] == "total"}
    gain, loss = (totals[k] for k in ("Rush Yds Gained", "Rush Yds Lost"))
    offset = int(loss["home_value"]) + 1
    for row in (gain, loss):
        row["home_value"] = str(int(row["home_value"]) - offset)
    with pytest.raises(ValueError, match="invalid NCAA totals"):
        _compare(**capture)


def test_punt_missing_from_tail_cannot_pass_on_offensive_totals() -> None:
    capture = _capture()
    plays = capture["tables"]["pbp"]
    punt = plays.pop(8)
    assert (punt["drive_number"], punt["play_number"], punt["play_type"]) == (1, 9, "punt")
    result = _compare(**capture)
    assert result["flags"] == ["drive_ending"]
    assert not result["differences"]


def test_drive_needs_independent_count() -> None:
    capture = _capture()
    capture["tables"]["drives"][0]["n_plays"] = None
    assert _compare(**capture)["flags"] == ["drive_play_count"]


def test_enforced_fourth_down_penalty_is_terminal_but_not_a_live_attempt() -> None:
    data = json.loads((DATA / "ncaa_401644689_drive27.json").read_bytes())
    drive, plays = data["drive"], data["plays"]
    assert drive["n_plays"] == 10 and not _drive_flags(drive, plays)
    assert _drive_flags(drive, [p for p in plays if p["play_number"] != 13]) == {"drive_ending"}


def test_unverified_kick_reports_exact_drive_and_snap() -> None:
    capture = _capture()
    punt = capture["tables"]["pbp"][8]
    assert punt["play_type"] == "punt"
    punt["no_play"] = None
    report = _compare(**capture)
    (issue,) = report["drive_issues"]
    assert issue["drive_number"] == 1 and issue["expected"] == "PUNT"
    assert issue["flags"] == ["drive_ending", "unknown_live_status"]
    assert issue["unknown_live_plays"] == [9]
    assert issue["last_snaps"][0]["play_number"] == 9
    assert issue["last_snaps"][0]["no_play"] is None


def test_ambiguous_fourth_down_penalty_stays_unresolved() -> None:
    data = json.loads((DATA / "ncaa_401644689_drive27.json").read_bytes())
    fourth = next(p for p in data["plays"] if p["play_number"] == 13)
    fourth["no_play"] = None
    assert _drive_flags(data["drive"], data["plays"]) == {"drive_ending", "unknown_live_status"}
