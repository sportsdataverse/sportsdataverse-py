"""The CFB team box's ``first_downs`` is ESPN's count: touchdowns included, each play once.

``first_downs_created`` + ``penalty_first_downs_created`` (the sum a reader had before) counts a penalty first
down on a scrimmage play twice. ``first_downs`` and its passing / rushing / penalty parts come from
``first_down_yards`` / ``first_down_penalty``, through the one rule (``football.box._first_down_counts``) the
ESPN parity check uses.

Real captures, parsed offline; ESPN's own ``firstDowns`` is the judge. Between them they hold an overtime
game before 2014, touchdowns on 4th down, a pick-six, and fouls on plays that gained the line themselves.
"""

from __future__ import annotations

import functools
import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from sportsdataverse.football.box import _first_down_box, _first_down_counts
from sportsdataverse.validation.box_reconcile import evaluate_box

pytestmark = pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning")

FIX = Path(__file__).parent / "fixtures"
PARTS = ("passing_first_downs", "rushing_first_downs", "penalty_first_downs")
#: game -> (fixture, {team: (passing, rushing, penalty)}); the parts are ours, ESPN's box has only the total
GAMES = {
    272870068: ("summary_272870068_trimmed.json.gz", {68: (16, 14, 0), 2440: (8, 19, 0)}),
    400869817: ("summary_400869817.json", {6: (16, 8, 0), 2447: (5, 7, 0)}),
    400548203: ("nm0293/summary_400548203_trimmed.json.gz", {2032: (9, 10, 3), 328: (6, 12, 1)}),
    400869478: ("pass_rule_leftovers/summary_400869478_trimmed.json.gz", {150: (9, 13, 2), 259: (9, 13, 1)}),
}
#: ESPN has one more for Nevada than the plays show
ESPN_EXTRA = {2440: 1}


@functools.cache
def _process(gid: int):
    path = FIX / GAMES[gid][0]
    with gzip.open(path, "rt", encoding="utf-8") if path.suffix == ".gz" else path.open(encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = CFBPlayProcess(gameId=gid, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    box = proc.run_processing_pipeline()["advBoxScore"]
    espn = {
        int(t["team"]["id"]): next(int(s["displayValue"]) for s in t["statistics"] if s["name"] == "firstDowns")
        for t in summary["boxscore"]["teams"]
    }
    return proc.plays_frame, box, {int(r["pos_team"]): r for r in box["team"]}, espn


def _plays(gid: int, *flags: str) -> pl.DataFrame:
    return _process(gid)[0].filter(pl.all_horizontal((pl.col(f) == True).fill_null(False) for f in flags))  # noqa: E712


@pytest.mark.parametrize("gid", GAMES)
def test_the_total_is_espns_and_the_parts_add_up_to_it(gid):
    _, _, team, espn = _process(gid)
    assert set(team) == set(espn) == set(GAMES[gid][1])
    for tid, row in team.items():
        assert row["first_downs"] + ESPN_EXTRA.get(tid, 0) == espn[tid], tid
        assert tuple(row[p] for p in PARTS) == GAMES[gid][1][tid], tid
        assert sum(row[p] for p in PARTS) == row["first_downs"], tid


def test_the_created_columns_count_the_same_plays():
    _, _, team, _ = _process(272870068)
    created = {t: (r["first_downs_created"], r["penalty_first_downs_created"]) for t, r in team.items()}
    assert created == {68: (30, 1), 2440: (27, 1)}  # touchdowns in; the penalty one is already in the first number
    assert all(v[0] == team[t]["first_downs"] for t, v in created.items())


def test_a_touchdown_on_fourth_down_is_a_first_down():
    for gid, kind in ((272870068, "pass"), (400869478, "rush")):
        row = _plays(gid, "first_down_yards", "td_play", kind).filter(pl.col("start.down") == 4).row(0, named=True)
        assert row["first_down_created"] is True  # though the next row is the kickoff
        counts = _process(gid)[0].filter(pl.col("text") == row["text"]).select(**_first_down_counts()).row(0)
        assert counts == ((1, 1, 0, 0) if kind == "pass" else (1, 0, 1, 0))


def test_a_pick_six_is_nobodys_first_down():
    frame, _, _, _ = _process(400869817)
    pick = frame.filter(pl.col("int_td") == True)  # noqa: E712
    assert pick.height == 1 and pick.select(**_first_down_counts()).row(0) == (0, 0, 0, 0)


def test_a_foul_on_a_play_that_gained_the_line_counts_once_by_yards():
    gained = _plays(272870068, "first_down_yards", "penalty_1st_conv")
    assert gained.height >= 3
    total, passing, rushing, penalty = gained.select(**_first_down_counts()).row(0)
    assert (total, penalty) == (gained.height, 0) and min(passing, rushing) >= 1


def test_overtime_first_downs_count():
    frame, _, team, _ = _process(272870068)
    regulation = {r["pos_team"]: r for r in _first_down_box(frame.filter(pl.col("period") <= 4)).to_dicts()}
    assert all(team[t]["first_downs"] > regulation[t]["first_downs"] for t in team)


def test_a_first_down_flagged_neither_pass_nor_rush_goes_by_its_text():
    # the flags and texts of three release rows: a fumbled catch and a fumbled carry of 2026 and 2025 that ESPN
    # files as fumbles, and an own-fumble recovery of 2004
    frame = pl.DataFrame(
        {
            "pos_team": [1, 1, 1],
            "first_down_yards": [True, True, True],
            "first_down_penalty": [False, False, None],
            "pass": [False, False, None],
            "rush": [False, False, None],
            "text": [
                "CJ Bailey pass to J. Trader for 20 yds for a 1ST down, J. Trader fumbled, forced by A. Mitchell",
                "W. Wilson run for 9 yds, W. Wilson fumbled, forced by K. Efford, recovered by C. Hardy",
                "Rams fumble by David Anderson (CSU), recovered by David Anderson (CSU), advanced for no gain.",
            ],
        }
    )
    assert _first_down_box(frame).select("first_downs", *PARTS).row(0) == (3, 1, 2, 0)


def test_a_play_carrying_both_flags_would_count_once_by_yards():
    # add_series_data never sets both (0 of 736,931 flagged release plays, 2004-26); the rule does not rely on it
    play = {
        "pos_team": 1,
        "first_down_yards": True,
        "first_down_penalty": True,
        "pass": False,
        "rush": True,
        "text": "",
    }
    assert _first_down_box(pl.DataFrame([play])).select("first_downs", *PARTS).row(0) == (1, 0, 1, 0)


def test_a_play_without_a_team_adds_no_row():
    frame = _process(400869478)[0]
    orphan = frame.head(1).with_columns(pos_team=pl.lit(None, frame.schema["pos_team"]))
    assert _first_down_box(pl.concat([frame, orphan])).get_column("pos_team").sort().to_list() == [150, 259]


def test_the_reconcile_rule_reads_the_new_columns():
    frame, box, _, _ = _process(400869478)

    def total(rows: list[dict]):
        rules = {r.rule: r for r in evaluate_box(frame, {**box, "team": rows}, "cfb")}
        return rules["box.team_totals_match_plays"]

    assert total(box["team"]).n_violations == 0
    for column in ("first_downs", *PARTS):
        broken = [{**box["team"][0], column: box["team"][0][column] + 1}, *box["team"][1:]]
        assert [s["column"] for s in total(broken).samples] == [column]
    # a box stored before the columns existed is let off; one that lost a single column is not
    before = [{k: v for k, v in row.items() if k not in ("first_downs", *PARTS)} for row in box["team"]]
    assert total(before).n_violations == 0
    lost_one = [{k: v for k, v in row.items() if k != "penalty_first_downs"} for row in box["team"]]
    assert {s["column"] for s in total(lost_one).samples} == {"penalty_first_downs"}
