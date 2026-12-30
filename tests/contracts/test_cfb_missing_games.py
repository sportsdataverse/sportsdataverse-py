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
    assert result["unverified_totals"]
    assert {"drive_coverage", "box_totals"} <= set(result["flags"])


def test_duplicate_play_and_missing_total() -> None:
    capture = _capture()
    tables = capture["tables"]
    tables["pbp"].append(tables["pbp"][0])
    result = _compare(**capture)
    assert "play_sequence" in result["flags"]
    assert result["unverified_totals"]
    assert "play_sequence" in result["drive_issues"][0]["flags"]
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


def test_equal_gain_and_loss_errors_cannot_hide_behind_net_rushing() -> None:
    capture = _capture()
    for row in capture["tables"]["team_stats"]:
        if row["stat"] in {"Rush Yds Gained", "Rush Yds Lost"}:
            row["home_value"] = str(int(row["home_value"]) + 1)
    result = _compare(**capture)
    assert result["flags"] == ["box_totals"]
    assert result["differences"] == [
        {"side": "home", "stat": "Rush Yds Gained", "plays": 212, "ncaa": 213, "espn": None},
        {"side": "home", "stat": "Rush Yds Lost", "plays": 9, "ncaa": 10, "espn": None},
    ]


@pytest.mark.parametrize(
    ("field", "unknown"),
    [
        ("pass_complete", ["Completions", "Pass Yards"]),
        ("no_play", ["Pass Attempts", "Completions", "Pass Yards"]),
        ("yards_gained", ["Pass Yards"]),
    ],
)
def test_incomplete_passing_retains_other_checks(field: str, unknown: list[str]) -> None:
    capture = _capture()
    plays = [p for p in capture["tables"]["pbp"] if p["offense"] == "Iowa" and p["no_play"] is False]
    next(p for p in plays if p["play_type"] == "pass" and p["pass_complete"])[field] = None
    next(p for p in plays if p["play_type"] == "rush")["yards_gained"] += 1
    result = _compare(**capture)
    assert result["unverified_totals"] == [{"side": "away", "stat": stat} for stat in unknown]
    assert {"side": "away", "stat": "Net Rush Yards", "plays": 117, "ncaa": 116, "espn": 116} in result["differences"]
    assert all(item["stat"] not in unknown for item in result["differences"])


def test_unknown_rush_cannot_hide_mismatch_between_independent_boxes() -> None:
    capture = _capture()
    rush = next(
        p for p in capture["tables"]["pbp"] if p["offense"] == "Iowa" and p["play_type"] == "rush" and not p["no_play"]
    )
    rush["yards_gained"] = None
    team = next(box for box in capture["espn"]["boxscore"]["teams"] if box["homeAway"] == "away")
    next(stat for stat in team["statistics"] if stat["name"] == "rushingYards")["displayValue"] = "115"
    result = _compare(**capture)
    assert result["differences"] == [
        {"side": "away", "stat": "Net Rush Yards", "plays": None, "ncaa": 116, "espn": 115}
    ]
    assert "unknown yardage" in result["flags"]


def test_missing_and_interrupted_drive_starts_do_not_change_totals() -> None:
    capture = _capture()
    plays = capture["tables"]["pbp"]
    start = next(p for p in plays if p["drive_number"] == 1 and p["play_type"] == "drive_start")
    start["play_type"] = "timeout"
    assert _compare(**capture)["flags"] == ["drive_start"]
    start["play_type"] = "drive_start"
    next(p for p in plays if p["drive_number"] == 5 and p["play_type"] == "timeout")["play_type"] = "drive_start"
    result = _compare(**capture)
    assert result["flags"] == ["drive_start"]
    assert result["drive_issues"][0]["drive_number"] == 5


def test_premature_touchdown_and_impossible_interception_localize_by_drive() -> None:
    capture = _capture()
    plays = capture["tables"]["pbp"]
    first = next(p for p in plays if p["drive_number"] == 1 and p["play_type"] in {"pass", "rush"})
    first["is_touchdown"] = True
    intercepted = next(p for p in plays if p["turnover_type"] == "interception")
    intercepted["pass_complete"] = True
    result = _compare(**capture)
    by_drive = {row["drive_number"]: row for row in result["drive_issues"]}
    assert by_drive[1]["early_endings"] == [first["play_number"]]
    assert by_drive[1]["flags"] == ["premature_ending"]
    assert "interception_conflict" in by_drive[intercepted["drive_number"]]["flags"]


def test_same_espn_id_on_both_sides_invalidates_a_matching_final() -> None:
    capture = _capture()
    espn = capture["espn"]
    for pair in (espn["header"]["competitions"][0]["competitors"], espn["boxscore"]["teams"]):
        next(t for t in pair if t["homeAway"] == "away")["team"]["id"] = "194"
    with pytest.raises(ValueError, match="repeated ESPN team"):
        _compare(**capture)


def test_source_values_must_be_exact_integers() -> None:
    capture = _capture()
    row = next(r for r in capture["tables"]["team_stats"] if r["stat"] == "Rush Attempts")
    row["home_value"] = 40.5
    with pytest.raises(ValueError, match="invalid integer"):
        _compare(**capture)
    row["home_value"] = "40"
    capture["tables"]["linescore"][0]["points"] = False
    with pytest.raises(ValueError, match="invalid integer"):
        _compare(**capture)


@pytest.mark.parametrize(("source", "key"), [("drives", "drive_number"), ("drives", "period"), ("pbp", "play_number")])
def test_boolean_cannot_stand_in_for_first_coordinate(source: str, key: str) -> None:
    capture = _capture()
    row = capture["tables"][source][0]
    assert row[key] == 1
    row[key] = True
    with pytest.raises(ValueError, match="coordinates"):
        _compare(**capture)


def test_punt_cannot_also_be_a_made_field_goal() -> None:
    capture = _capture()
    punt = capture["tables"]["pbp"][8]
    assert punt["play_type"] == "punt"
    punt["fg_made"] = True
    assert "field_goal_conflict" in _compare(**capture)["flags"]


@pytest.mark.parametrize(
    ("kind", "field", "value", "issue"),
    [
        ("rush", "down", True, "invalid_snap_down"),
        ("rush", "down", 5, "invalid_snap_down"),
        ("rush", "pass_complete", True, "completion_on_non_pass"),
        ("pass", "yards_gained", -2, "incomplete_pass_yardage"),
        ("pass", "is_touchdown", True, "incomplete_pass_touchdown"),
        ("sack", "yards_gained", 1, "positive_sack_yardage"),
    ],
)
def test_conflicting_live_snap_preserves_exact_coordinates(kind, field, value, issue):
    capture = _capture()
    play = next(
        p
        for p in capture["tables"]["pbp"]
        if p["play_type"] == kind and not p["pass_complete"] and not p["turnover_type"] and p["no_play"] is False
    )
    play[field] = value
    report = _compare(**capture)
    assert issue in report["flags"]
    drive = next(d for d in report["drive_issues"] if d["drive_number"] == play["drive_number"])
    assert drive["snap_conflicts"] == [{"play_number": play["play_number"], "issues": [issue]}]


def test_penalty_or_return_yards_are_not_observed_pass_gains():
    capture = _capture()
    for p in capture["tables"]["pbp"]:
        if p["play_type"] == "pass" and not p["pass_complete"]:
            p["yards_gained"] = 5
            if p["turnover_type"] is None:
                p["penalty_flag"] = True
    assert "incomplete_pass_yardage" not in _compare(**capture)["flags"]


@pytest.mark.parametrize(
    ("field", "flag"),
    [
        ("id", "competition_identity"),
        ("completed", "unconfirmed_final"),
        ("period", "final_period"),
        ("winner", "final_winner"),
        ("espn_game_id", "crosswalk_game"),
    ],
)
def test_optional_competition_evidence_cannot_contradict_captured_final(field, flag):
    evidence = _capture()
    game = evidence["summary"]["game_id"]
    comp = evidence["espn"]["header"]["competitions"][0]
    comp.update(id=game, status={"type": {"completed": True, "state": "post"}, "period": 4})
    comp["competitors"][0]["winner"] = True
    row = evidence["tables"]["pbp"][0]
    row["espn_game_id"] = game
    assert not _compare(**evidence)["flags"]
    if field == "id":
        comp["id"] = 401644689
    elif field == "completed":
        comp["status"]["type"]["completed"] = 1
    elif field == "period":
        comp["status"]["period"] = 5
    elif field == "winner":
        comp["competitors"][0]["winner"] = False
    else:
        row["espn_game_id"] = "401644689"
    observed = _compare(**evidence)
    assert observed["flags"] == [flag]
    assert not observed["differences"]
