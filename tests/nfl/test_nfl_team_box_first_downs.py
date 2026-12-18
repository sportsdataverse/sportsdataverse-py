"""The NFL team box's ``first_downs`` and its parts against the ones in ESPN's own box (real captures, offline)."""

from __future__ import annotations

import functools
import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl import NFLPlayProcess
from sportsdataverse.validation.box_reconcile import evaluate_box

FIX = Path(__file__).parent / "fixtures"
#: our column -> ESPN's
COLUMNS = {
    "first_downs": "firstDowns",
    "passing_first_downs": "firstDownsPassing",
    "rushing_first_downs": "firstDownsRushing",
    "penalty_first_downs": "firstDownsPenalty",
}


@functools.cache
def _game(game_id: int) -> tuple[pl.DataFrame, dict, dict[int, dict], dict[int, dict]]:
    with gzip.open(next(FIX.rglob(f"summary_{game_id}*.json.gz")), "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = NFLPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_nfl_pbp(summary=summary)
    box = proc.run_processing_pipeline()["advBoxScore"]
    espn = {
        int(t["team"]["id"]): {
            s["name"]: int(s["displayValue"]) for s in t["statistics"] if s["name"] in COLUMNS.values()
        }
        for t in summary["boxscore"]["teams"]
    }
    return proc.plays_frame, box, {r["pos_team"]: r for r in box["team"]}, espn


@pytest.mark.parametrize(
    ("game_id", "team"),
    [
        (401873055, 18),  # 2026, one play gained the line and drew a penalty first down
        (401671712, 16),  # 2024, a foul's yards on a play short of the line
        (321230025, 25),  # 2012
        (271216005, 2),  # 2007
        (221013007, 15),  # 2002, its penalty first down inferred from the next snap
    ],
)
def test_the_box_is_espns(game_id, team):
    _, _, ours, espn = _game(game_id)
    assert {v: ours[team][k] for k, v in COLUMNS.items()} == espn[team]
    assert ours[team]["first_downs"] == sum(ours[team][k] for k in list(COLUMNS)[1:])


def test_a_play_that_gained_the_line_and_drew_a_penalty_first_down_counts_in_both():
    plays, _, ours, _ = _game(401873055)
    mine = plays.filter(pl.col("pos_team") == 18)
    both = mine.filter(pl.col("first_down_yards") & (pl.col("penalty_1st_conv") == True))  # noqa: E712
    assert both.height == 1 and both["first_down_created"].to_list() == [True]
    assert ours[18]["first_downs"] == mine["first_down_created"].sum() + 1


def test_a_play_a_penalty_wiped_out_gives_only_the_fouls_first_down():
    plays, _, _, _ = _game(401873055)
    wiped = plays.filter(pl.col("penalty_no_play") == True)  # noqa: E712
    assert wiped.height > 3 and not wiped["first_down_yards"].any()
    assert wiped["first_down_created"].to_list() == wiped["penalty_1st_conv"].fill_null(False).to_list()


def test_the_reconcile_rule_reads_the_columns():
    plays, box, _, _ = _game(401873055)

    def total(rows: list[dict]):
        rules = {r.rule: r for r in evaluate_box(plays, {**box, "team": rows}, "nfl")}
        return rules["box.team_totals_match_plays"]

    assert total(box["team"]).n_violations == 0
    for column in COLUMNS:
        broken = [{**box["team"][0], column: box["team"][0][column] + 1}, *box["team"][1:]]
        assert [s["column"] for s in total(broken).samples] == [column]
    # a box stored before the columns existed is let off
    before = [{k: v for k, v in row.items() if k not in COLUMNS} for row in box["team"]]
    assert total(before).n_violations == 0
