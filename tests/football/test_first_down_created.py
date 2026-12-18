"""``first_down_created`` counts a first down as ESPN's box does, on real plays of both leagues.

``fixtures/first_down_plays.json`` holds one real play per case, with the inputs of the series step: college from the
``espn_cfb_pbp`` release, NFL from games parsed at abd28b43. The college distances of 0 are ESPN's way of storing goal
to go from the 10 or farther in 2005-2013.
"""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from sportsdataverse.football.box import _first_down_by_yards, _first_down_created
from sportsdataverse.nfl import NFLPlayProcess
from sportsdataverse.nfl.nfl_pbp import _nfl_first_down_created

PLAYS = json.loads((Path(__file__).parent / "fixtures" / "first_down_plays.json").read_text(encoding="utf-8"))
BOOLS = ("pass", "rush", "td_play", "offense_score_play", "change_of_pos_team", "kickoff_play", "punt", "turnover_vec")
BOOLS += ("downs_turnover", "scoring_play", "penalty_1st_conv", "penalty_declined", "penalty_offset")
BOOLS += ("penalty_no_play", "penalty_negated_play", "penalty_flag")


def _series(play: dict) -> pl.DataFrame:
    """The play through its league's own series step, then the flag."""
    rows = play["row"] if isinstance(play["row"], list) else [play["row"]]
    frame = pl.DataFrame(rows).with_columns(
        pl.col(*BOOLS).cast(pl.Boolean),
        pl.col("start.distance", "start.yardsToEndzone", "statYardage").cast(pl.Float64),
        penalty_enforcement=pl.col("penalty_enforcement").cast(pl.String),
        half=pl.lit(1),
    )
    if play["league"] == "cfb":
        out = CFBPlayProcess(gameId=1)._CFBPlayProcess__add_series_data(frame)
        return out.with_columns(first_down_created=_first_down_created())
    out = NFLPlayProcess(gameId=1)._NFLPlayProcess__add_series_data(frame)
    return out.with_columns(first_down_created=_nfl_first_down_created())


@pytest.mark.parametrize("play", PLAYS, ids=lambda p: f"{p['league']}: {p['case']}")
def test_a_play_counts_as_espn_counts_it(play):
    assert _series(play)["first_down_created"].to_list() == [play["want"]["first_down_created"]]


@pytest.mark.parametrize("play", [p for p in PLAYS if "by_yards" in p["want"]], ids=lambda p: p["case"])
def test_the_plays_own_yards_decide_where_a_foul_was_added(play):
    """``statYardage`` holds the foul's yards too, so ``first_down_yards`` alone can't tell."""
    frame = _series(play)
    assert frame.select(_first_down_by_yards(nfl=True)).item() is play["want"]["by_yards"]


def test_a_distance_of_0_leaves_the_series_rule_alone():
    """The series ladder still reads the play as R does: the row after it starts a new series by yards."""
    play = next(p for p in PLAYS if p["case"] == "distance 0, no word of a first down")
    following = next(p for p in PLAYS if p["row"]["id"] == "293180197177")
    out = _series({**play, "row": [play["row"], following["row"]]})
    assert out["start.distance"].to_list() == [0, 9] and out["first_down_yards"].to_list() == [False, False]
    assert out["firstD_by_yards"].to_list() == [False, True] and out["new_series"][1]


def test_the_leagues_differ_only_on_touchdowns():
    """The same goal-to-go touchdown is a first down in ESPN's NFL box and none in its college box."""
    play = next(p for p in PLAYS if p["case"] == "goal-to-go touchdown" and p["league"] == "cfb")
    frame = _series(play)
    assert frame.select(_first_down_by_yards(nfl=True)).item() is True
    assert frame.select(_first_down_by_yards()).item() is False
