"""Rows ESPN typed a run, pass or punt that only say whose ball it is or that a period ended, and the series around
them (NM-0360). Real captures: ``tests/cfb/fixtures/note_rows``.
"""

from __future__ import annotations

import gzip
import json
from functools import cache
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import _NOTE_ONLY_RE, CFBPlayProcess
from sportsdataverse.football.series import _new_possession

pytestmark = [
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning"),
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.PlayOrderWarning"),
]

FIX = Path(__file__).parent / "fixtures" / "note_rows"


@cache
def _plays(game_id: int) -> pl.DataFrame:
    summary = json.loads(gzip.decompress((FIX / f"{game_id}.json.gz").read_bytes()))
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame.with_columns(pl.col("id").cast(pl.Int64))


def _series(game_id: int, *play_ids: int) -> list[tuple[int, str | None]]:
    """``(series, series_result)`` of each play, in the order given."""
    rows = {row["id"]: row for row in _plays(game_id).select("id", "series", "series_result").to_dicts()}
    return [(rows[play]["series"], rows[play]["series_result"]) for play in play_ids]


@pytest.mark.parametrize(
    "text",
    [
        "OKST ball on OKST 25.",
        "WFrst ball on Syrac 25.",
        "Start of 2nd quarter, BYU ball on BYU28.",
        "End of 4th Quarter",
        "End of OT",
        "End of the half.",
    ],
)
def test_a_note_and_nothing_else_is_matched(text):
    assert pl.select(pl.lit(text).str.contains(_NOTE_ONLY_RE)).item()


def test_the_notes_leave_the_plays():
    # all three stood as snaps: a run, a completion and a passing touchdown
    ids = _plays(323290201)["id"].to_list()
    assert not {323290201109, 323290201117, 323290201176} & set(ids)
    # "End of OT", a run
    assert 401532412104855001 not in _plays(401532412)["id"].to_list()


def test_a_play_whose_text_opens_with_a_marker_stays():
    # "End of 1st half, clock 00:00, start of 3rd quarter, ... Kevin Kolb pass complete": the text says a play too
    plays = _plays(252440248).filter(pl.col("id").is_in([252440248057, 252440248099]))
    assert plays.select("rush", "pass").rows() == [(True, False), (False, True)]


def test_two_possessions_under_one_drive_id_are_two_series():
    # Oklahoma's touchdown, the kickoff and Oklahoma State's drive share a drive id
    td, kickoff, next_drive = _series(323290201, 323290201105, 323290201107, 323290201110)
    assert td == kickoff == (td[0], "Touchdown")
    assert next_drive == (td[0] + 1, "First down")
    # Oklahoma State's own touchdown read "First down": Oklahoma's next drive was in its series
    assert [result for _, result in _series(323290201, 323290201114, 323290201118)] == ["Touchdown", "First down"]
    # an interception ends the series it was thrown in
    thrown, after = _series(323290201, 323290201096, 323290201098)
    assert thrown[1] == "Turnover" and after[0] == thrown[0] + 1


def test_an_overtime_drive_is_one_series_across_the_dropped_marker():
    drive = _series(401532412, 401532412105272150, 401532412105273151, 401532412105274152)
    assert len({series for series, _ in drive}) == 1


def test_a_kickoff_filed_before_its_touchdown_starts_nothing():
    # Eastern Illinois runs to the 2, ESPN's kickoff row for the score, then the 2-yard touchdown itself
    run, kickoff, touchdown = _series(400547960, 400547960104887018, 400547960104887019, 400547960104934201)
    assert run == kickoff == touchdown == (run[0], "Touchdown")


def test_one_play_filed_under_the_other_team_does_not_split_a_series():
    # ESPN files a North Texas pass under Ball State, between North Texas plays; the snap-side repair gives it back
    plays = _plays(292462050).sort("game_play_number")
    at = plays["id"].to_list().index(292462050181)
    row, last = plays.row(at, named=True), plays.row(at - 1, named=True)
    assert row["pos_team"] == last["pos_team"] == 249
    assert row["series"] == last["series"]
    # as ESPN files it, which is how a snap the repair can't prove stays: still one possession
    as_filed = pl.when(pl.col("id") == 292462050181).then(pl.lit(2050)).otherwise(pl.col("pos_team"))
    kickoff = pl.col("type.text").str.contains("(?i)kickoff")
    opens = plays.with_columns(pos_team=as_filed).select(_new_possession(~kickoff, kickoff)).to_series()
    assert opens[at - 1 : at + 2].to_list() == [False, False, False]
