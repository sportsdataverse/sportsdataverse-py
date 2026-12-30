"""The coaching-staff log, on the 2026-27 roster captures that lost two head coaches."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from sportsdataverse.scrape.stats import season_capture as sc
from sportsdataverse.scrape.stats.staff_log import staff_log_from_captures, update_staff_log

#: ``{team id: [[capture date, commonteamroster payload], ...]}``: every version of the
#: Coaches table the daily captures stored, Oct 22 to Dec 24, 2026 (see the fixture README).
CAPTURES = json.loads(
    (Path(__file__).parents[1] / "fixtures" / "scrape_stats" / "nba_2027_staff_captures.json").read_text("utf-8")
)
SACRAMENTO, WASHINGTON, MIAMI = "1610612758", "1610612764", "1610612748"


def _rows(log: dict) -> list[dict]:
    """The log's rows as dicts."""
    (table,) = log["resultSets"]
    return [dict(zip(table["headers"], row, strict=True)) for row in table["rowSet"]]


def _moves(log: dict) -> list[tuple]:
    """Every row that opened or closed after the log began."""
    return [
        (row["COACH_NAME"], row["COACH_TYPE"], row["FIRST_SEEN"], row["GONE_BY"])
        for row in _rows(log)
        if row["FIRST_SEEN"] or row["GONE_BY"]
    ]


def _staff(roster: dict) -> set[tuple]:
    """``(coach id, role)`` of everybody a roster capture lists."""
    (table,) = [t for t in roster["resultSets"] if t["name"] == "Coaches"]
    records = [dict(zip(table["headers"], row, strict=True)) for row in table["rowSet"]]
    return {(r["COACH_ID"], r["COACH_TYPE"]) for r in records}


def test_a_fired_head_coach_and_his_successor_are_both_in_the_log():
    """Neither Christie nor Keefe is in his team's latest capture."""
    assert _moves(staff_log_from_captures(CAPTURES[SACRAMENTO])) == [
        ("Doug Christie", "Head Coach", None, "2026-12-04"),
        ("Mike Woodson", "Associate Head Coach", None, "2026-12-04"),
        ("Mike Woodson", "Interim Head Coach", "2026-12-04", None),
    ]
    assert _moves(staff_log_from_captures(CAPTURES[WASHINGTON])) == [
        ("Brian Keefe", "Head Coach", None, "2026-11-30"),
        ("Adam Caporn", "Lead Assistant Coach", None, "2026-11-30"),
        ("J.J. Outlaw", "Assistant Coach", None, "2026-12-03"),
        ("Adam Caporn", "Interim Head Coach", "2026-11-30", None),
        ("JJ Outlaw", "Lead Assistant Coach", "2026-12-03", None),
    ]


def test_a_midseason_hire_carries_the_day_he_was_first_listed():
    assert _moves(staff_log_from_captures(CAPTURES[MIAMI])) == [
        ("Dan Bisaccio", "Assistant Coach", "2026-12-20", None),
    ]


@pytest.mark.parametrize("team", sorted(CAPTURES))
def test_the_open_rows_are_always_the_capture(team):
    """After every capture the log says who is on the staff now, and forgets nobody."""
    log, seen = None, set()
    for date, roster in CAPTURES[team]:
        log = update_staff_log(log, roster, date)
        seen |= _staff(roster)
        rows = _rows(log)
        assert {(r["COACH_ID"], r["COACH_TYPE"]) for r in rows if r["GONE_BY"] is None} == _staff(roster)
        assert {(r["COACH_ID"], r["COACH_TYPE"]) for r in rows} == seen


def test_the_log_reads_like_a_stats_answer():
    log = staff_log_from_captures(CAPTURES[MIAMI])
    (coaches,) = CAPTURES[MIAMI][0][1]["resultSets"]
    assert log["resource"] == "coachingstafflog"
    assert log["parameters"] == {"TeamID": 1610612748, "Season": "2026"}
    assert log["resultSets"][0]["headers"] == [*coaches["headers"], "FIRST_SEEN", "GONE_BY"]


def test_an_unchanged_or_empty_staff_changes_nothing():
    date, roster = CAPTURES[MIAMI][-1]
    log = staff_log_from_captures(CAPTURES[MIAMI])
    assert update_staff_log(log, roster, "2026-12-25") is log
    empty = copy.deepcopy(roster)
    empty["resultSets"][0]["rowSet"] = []
    for gap in (empty, {"resultSets": []}, {}, None):
        assert update_staff_log(log, gap, "2026-12-25") is log
        assert update_staff_log(None, gap, "2026-12-25") is None


def test_a_respelled_name_is_no_change_and_a_return_is_a_new_row():
    (before, start), (after, now) = CAPTURES[SACRAMENTO]
    log = staff_log_from_captures(CAPTURES[SACRAMENTO])
    respelled = copy.deepcopy(now)
    table = respelled["resultSets"][0]
    name = table["headers"].index("COACH_NAME")
    for row in table["rowSet"]:
        row[name] = row[name].upper()
    assert update_staff_log(log, respelled, "2026-12-25") is log
    back = [r for r in _moves(update_staff_log(log, start, "2026-12-25")) if r[0] == "Doug Christie"]
    assert back == [
        ("Doug Christie", "Head Coach", None, "2026-12-04"),
        ("Doug Christie", "Head Coach", "2026-12-25", None),
    ]


def test_updating_leaves_the_old_log_alone():
    log = update_staff_log(None, CAPTURES[SACRAMENTO][0][1], "2026-10-21")
    was = copy.deepcopy(log)
    assert update_staff_log(log, CAPTURES[SACRAMENTO][1][1], "2026-12-04") is not log
    assert log == was


def test_something_else_is_not_taken_for_a_log():
    for other in ({}, {"resultSets": []}, CAPTURES[MIAMI][0][1]):
        with pytest.raises(ValueError, match="not a coaching staff log"):
            update_staff_log(other, CAPTURES[MIAMI][0][1], "2026-12-25")


@pytest.fixture
def sweep(tmp_path, monkeypatch):
    """Run ``capture_season`` for Sacramento alone, answering with the given roster."""
    monkeypatch.setattr(sc, "_EMPTY_REFRESH_PAUSE_S", 0)
    kwargs = {
        "season_type_all_star": "Regular Season",
        "measure_type_detailed_defense": "Base",
        "per_mode_detailed": "Totals",
    }
    monkeypatch.setattr(sc, "plan_season", lambda *_a: iter([("leaguedashteamstats", "base", kwargs)]))
    teams = {"resultSets": [{"name": "LeagueDashTeamStats", "headers": ["TEAM_ID"], "rowSet": [[int(SACRAMENTO)]]}]}
    module = SimpleNamespace(nba_stats_commonteamroster=None)
    messages: list[str] = []

    def run(roster, refresh=True):
        """One sweep. Returns its counts."""
        return sc.capture_season(
            2026,
            tmp_path,
            lambda endpoint, _kwargs: teams if endpoint == "leaguedashteamstats" else roster,
            module,
            "nba_stats",
            "00",
            log=messages.append,
            refresh=refresh,
        )

    run.path = tmp_path / "coachingstafflog" / "2027" / f"{SACRAMENTO}.json"
    run.messages = messages
    return run


def test_a_refresh_keeps_the_log_and_starts_it_from_the_capture_it_replaces(sweep):
    (_, before), (_, after) = CAPTURES[SACRAMENTO]
    assert sweep(before, refresh=False) == (2, 0, 0)
    assert not sweep.path.exists()  # a finished season's backfill has no yesterday to compare with
    assert sweep(after) == (2, 0, 0)  # the log is not in the counts
    log = json.loads(sweep.path.read_text("utf-8"))
    assert [(name, role, bool(first), bool(gone)) for name, role, first, gone in _moves(log)] == [
        ("Doug Christie", "Head Coach", False, True),
        ("Mike Woodson", "Associate Head Coach", False, True),
        ("Mike Woodson", "Interim Head Coach", True, False),
    ]
    written = sweep.path.stat().st_mtime_ns
    sweep(after)
    assert sweep.path.stat().st_mtime_ns == written  # same staff, same file
    assert not sweep.messages


def test_an_unreadable_log_is_reported_and_left_alone(sweep):
    (_, before), (_, after) = CAPTURES[SACRAMENTO]
    sweep(before)
    sweep.path.write_text('{"resultSets": [', "utf-8")
    assert sweep(after) == (2, 0, 0)
    assert sweep.path.read_text("utf-8") == '{"resultSets": ['
    assert len(sweep.messages) == 1 and "unreadable" in sweep.messages[0]


@pytest.mark.parametrize("source", ["roster", "log"])
@pytest.mark.parametrize("damage", ["duplicate", "short", "extra", "non_text", "missing_rows", "no_role"])
def test_damaged_staff_records_cannot_close_an_open_role(source, damage):
    (_, start), (after, roster) = copy.deepcopy(CAPTURES[SACRAMENTO])
    log = update_staff_log(None, start, after)
    (table,) = (roster if source == "roster" else log)["resultSets"]
    if damage == "duplicate":
        table["headers"][-1] = table["headers"][0]
    elif damage == "short":
        table["rowSet"][-1].pop()
    elif damage == "extra":
        table["rowSet"][0].append(table["rowSet"][0][-1])
    elif damage == "no_role":
        table["headers"][table["headers"].index("COACH_TYPE")] = "COACH_ROLE"
    elif damage == "non_text":
        table["headers"][0] = []
    else:
        del table["rowSet"]
    before = copy.deepcopy(log)
    with pytest.raises(ValueError, match="Coaches|CoachingStaffLog"):
        update_staff_log(log, roster, after)
    assert log == before


def test_missing_id_column_cannot_replace_an_entire_staff():
    (date, roster), _ = CAPTURES[SACRAMENTO]
    names = copy.deepcopy(roster)
    (table,) = names["resultSets"]
    i = table["headers"].index("COACH_ID")
    table["headers"].pop(i)
    for row in table["rowSet"]:
        row.pop(i)

    by_name = update_staff_log(None, names, date)
    assert update_staff_log(by_name, names, date) is by_name
    by_id = update_staff_log(None, roster, date)
    for old, new in ((by_id, names), (by_name, roster)):
        with pytest.raises(ValueError, match="different identity"):
            update_staff_log(old, new, date)


@pytest.mark.parametrize("field", ["COACH_ID", "COACH_TYPE"])
def test_missing_identity_or_role_does_not_start_a_new_stint(field):
    (date, roster), _ = copy.deepcopy(CAPTURES[SACRAMENTO])
    log = update_staff_log(None, roster, date)
    (table,) = roster["resultSets"]
    table["rowSet"][0][table["headers"].index(field)] = None
    with pytest.raises(ValueError, match="identity|role"):
        update_staff_log(log, roster, date)
