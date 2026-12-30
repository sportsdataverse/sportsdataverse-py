"""Regressions from the December 28 WBB raw coverage alert."""

import json
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from tools.validation.checks.raw_capture import check_unlinked, source_config
from tools.validation.raw_repo import RawRepo, link_schedule, load_schedule

CAPTURE = Path(__file__).parent / "fixtures/raw_captures/ncaa/wbb_unlinked.json"


def _review(root, capture):
    repo = RawRepo(root)
    for name in ("teams", "schedules"):
        path = root / "wbb" / name / "parquet" / "2026.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        pl.DataFrame(capture[name]).write_parquet(path)
    spec = source_config("wbb_raw")["schedule"]
    pl.DataFrame(capture["missing"]).with_columns(season=2026, status_type_completed=True).write_parquet(
        root / spec["path"]
    )
    linked = load_schedule(repo, spec)
    own = linked.select("date", "season", "completed", "id", pl.lit(None, dtype=pl.String).alias("espn_game_id"))
    schedule = link_schedule(own, linked, "espn_game_id")
    cfg = source_config("ncaa_wbb_raw")
    (finding,) = check_unlinked(cfg, schedule, [2026], date(2026, 12, 28), repo=repo)
    assert finding.actual == 11
    assert finding.locator["play_feeds"] == {"advertised": 10, "unavailable": 1, "unknown": 0}
    return finding.locator["school_evidence"]


def test_school_gaps_are_counted_once_per_final(tmp_path):
    scope = _review(tmp_path, json.loads(CAPTURE.read_bytes()))
    assert scope["affected_games"] == 10
    assert {s["ncaa"] for s in scope["missing_schools"]} == {"610273", "610014", "610636", "611189"}
    assert sum(len(s["games"]) for s in scope["missing_schools"]) == 16
    assert scope["canceled_by_both"] == ["401823071"]
    assert set(scope["outside_crosswalk"]) == {"131731", "131664", "123546", "2905"}


@pytest.mark.parametrize("field,value", [("detail", None), ("contest_id", "6478927"), ("home_score", 0)])
def test_one_sided_or_disputed_cancellation_is_inconclusive(tmp_path, field, value):
    capture = json.loads(CAPTURE.read_bytes())
    capture["schedules"][0][field] = value
    assert _review(tmp_path, capture)["canceled_by_both"] == []


def test_unreliable_season_evidence_preserves_the_main_alert(tmp_path):
    capture = json.loads(CAPTURE.read_bytes())
    capture["teams"][0]["season"] = "2025"
    assert _review(tmp_path, capture) == "unavailable (ValueError)"


def test_repeated_side_and_inconsistent_school_ids_are_not_missing_schools(tmp_path):
    capture = json.loads(CAPTURE.read_bytes())
    capture["teams"].pop()
    capture["missing"][1]["home_id"] = capture["missing"][1]["away_id"]
    scope = _review(tmp_path, capture)
    assert scope["invalid_matchups"] == ["401824238"]
    assert len(scope["inconsistent_schools"]) == 1
    assert scope["canceled_by_both"] == []


def test_ncaa_key_listed_under_the_wrong_espn_id_is_disputed(tmp_path):
    capture = json.loads(CAPTURE.read_bytes())
    original = capture["teams"][0]["espn_team_id"]
    capture["teams"][0]["espn_team_id"] = "2130"
    scope = _review(tmp_path, capture)
    assert set(scope["inconsistent_schools"]) == {"2130", original}
    assert scope["canceled_by_both"] == []
    assert all(s["espn"] != "2130" for s in scope["missing_schools"])


def test_school_conflicts_identify_the_incomplete_source(tmp_path):
    capture = json.loads(CAPTURE.read_bytes())
    capture["teams"].pop()
    scope = _review(tmp_path, capture)
    assert scope["school_sources"] == {"2329": {"teams": "absent", "schedules": "matched"}}
    assert scope["disputed_cancellations"] == {"401823071": "school_conflict"}


def test_shared_ncaa_key_does_not_hide_other_missing_schools(tmp_path):
    capture = json.loads(CAPTURE.read_bytes())
    capture["teams"].append({**capture["teams"][0], "espn_team_id": "2130"})
    scope = _review(tmp_path, capture)
    assert scope["inconsistent_schools"] == ["2130", "2426"]
    assert scope["school_sources"]["2426"]["teams"] == "conflict"
    assert len(scope["missing_schools"]) == 3
    assert scope["canceled_by_both"] == []


@pytest.mark.parametrize(
    "field,value,reason",
    [
        ("opponent_espn_team_id", "2426", "opponent_id"),
        ("opponent_espn_team_id", None, "opponent_id"),
        ("opponent", "Navy", "team_labels"),
        ("home", "Lehigh", "team_labels"),
        ("detail", None, "status"),
        ("away_score", 0, "contest_or_score"),
        ("game_date", None, "invalid_date"),
        ("opponent_id", None, "missing_side"),
    ],
)
def test_cancellations_require_consistent_opponents_and_results(tmp_path, field, value, reason):
    capture = json.loads(CAPTURE.read_bytes())
    capture["schedules"][0][field] = value
    scope = _review(tmp_path, capture)
    assert scope["disputed_cancellations"] == {"401823071": reason}
    assert scope["canceled_by_both"] == []
    assert scope["affected_games"] == 10


def test_repeated_schedule_row_blocks_cancellation(tmp_path):
    capture = json.loads(CAPTURE.read_bytes())
    capture["schedules"].append(capture["schedules"][0].copy())
    scope = _review(tmp_path, capture)
    assert scope["disputed_cancellations"] == {"401823071": "repeated_side"}
    assert scope["canceled_by_both"] == []


def test_one_ncaa_cancellation_cannot_explain_two_espn_finals(tmp_path):
    capture = json.loads(CAPTURE.read_bytes())
    first, other = capture["missing"][:2]
    other.update(date=first["date"], home_id=first["away_id"], away_id=first["home_id"])
    scope = _review(tmp_path, capture)
    assert scope["disputed_cancellations"] == {"401823071": "multiple_finals", "401824238": "multiple_finals"}
    assert scope["canceled_by_both"] == []


@pytest.mark.parametrize(
    "table,field,value,reason",
    [
        ("teams", "team", "Lehigh", "school_listing_name"),
        ("teams", "season_ncaa", "2024-25", "school_listing_season"),
        ("schedules", "is_neutral", True, "venue_conflict"),
        ("schedules", "is_neutral", None, "venue_conflict"),
        ("schedules", "attendance", 1, "attendance_recorded"),
        ("teams", None, None, "school_listing_count"),
    ],
)
def test_cancellation_context_requires_independent_school_and_venue_agreement(tmp_path, table, field, value, reason):
    capture = json.loads(CAPTURE.read_bytes())
    rows = capture[table]
    if field:
        rows[0][field] = value
    else:
        rows.append(rows[0].copy())
    scope = _review(tmp_path, capture)
    assert scope["disputed_cancellations"] == {"401823071": reason}
    assert scope["affected_games"] == 10
    assert scope["canceled_by_both"] == []


def test_pair_dependencies_are_order_independent_and_partition_affected_finals(tmp_path):
    capture = json.loads(CAPTURE.read_bytes())
    result = _review(tmp_path, capture)
    dependencies = result["school_dependencies"]
    assert dependencies["one_school"] == {}
    assert dependencies["school_pairs"] == {
        "2130,2441": ["401824238", "401824243"],
        "2130,2385": ["401824240", "401824241"],
        "2385,2441": ["401825818", "401825819"],
    }
    other = dependencies["other_blockers"]
    assert len(other) == 4 and other["401825813"] == {"missing": ["2441"], "unresolved": ["131731"]}
    assert sum(map(len, dependencies["school_pairs"].values())) + len(other) == result["affected_games"]


def test_partial_school_recovery_keeps_the_opponent_blocked_until_both_sources_match(tmp_path):
    capture = json.loads(CAPTURE.read_bytes())
    school = next(s for s in _review(tmp_path, capture)["missing_schools"] if s["espn"] == "2130")
    row = {"espn_team_id": school["espn"], "ncaa_team_id": school["ncaa"]}
    capture["teams"].append({**capture["teams"][0], **row})
    result = _review(tmp_path, capture)["school_dependencies"]
    assert result["other_blockers"]["401824238"] == {"missing": ["2441"], "unresolved": ["2130"]}
    assert result["one_school"] == {}
    capture["schedules"].append(
        {**capture["schedules"][0], "team_id": school["ncaa"], "espn_team_id": "2130", "detail": None}
    )
    result = _review(tmp_path, capture)["school_dependencies"]
    assert result["one_school"] == {"2441": ["401824238", "401824243"], "2385": ["401824240", "401824241"]}
    assert result["school_pairs"] == {"2385,2441": ["401825818", "401825819"]}
