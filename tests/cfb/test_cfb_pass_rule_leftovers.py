"""Kick and fumble returns the field contradicts, and four play flags ESPN's type hides.

``kick_rows.parquet`` holds 643 rows of the ``espn_cfb_pbp`` release (2004-26, read 2026-12-15): every punt and
kickoff whose text or yardage states a loss on the kick, every kickoff return for a loss and every punt return
that lost 15 yards or more. The four summaries are ``trimmed`` captures (fixtures/README.md).
"""

from __future__ import annotations

import functools
import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess, _unmirror_kick_landings
from tools.validation.checks import definitional

FIX = Path(__file__).parent / "fixtures" / "pass_rule_leftovers"
pytestmark = pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning")


@functools.cache
def _kicks() -> tuple[pl.DataFrame, pl.DataFrame]:
    rows = pl.read_parquet(FIX / "kick_rows.parquet")
    return rows, _unmirror_kick_landings(rows)


@functools.cache
def _plays(game_id: int) -> pl.DataFrame:
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=json.loads(gzip.decompress((FIX / f"summary_{game_id}_trimmed.json.gz").read_bytes())))
    return pl.DataFrame(proc.run_processing_pipeline()["plays"], infer_schema_length=None)


def _one(df: pl.DataFrame, text: str) -> dict:
    rows = df.filter(pl.col("text").str.contains(text, literal=True))
    assert rows.height == 1, (text, rows.height)
    return rows.row(0, named=True)


def _violations(df: pl.DataFrame, col: str) -> int:
    rule = next(r for r in definitional.RULES["cfb_pbp"] if r.name == f"{col}_range")
    return df.filter(rule.violation).height


@pytest.mark.parametrize(
    ("text", "kick", "back"),
    [
        ("Jason Robbins kickoff for a loss of 34 yards", 64, 19),  # to the Temple 1, back to the Temple 20
        ("Jamari Gilbert return for a loss of 87 yards to the InWrd 13", 65, 13),  # no length stated
        ("returned by - 34 for a loss of 15 yards to the Troy 21", 64, 73),  # a returner named by jersey
        ("Garrett Lefevre kickoff for a loss of 102 yards", None, None),  # no landing on the field fits
        # filed as kicked from the opponent's 15 (401114342), so a catch behind the spot proves nothing
        ("Shedro Louis return for a loss of 25 yards to the NMxSt 39", None, -25),
        ("Ryan Lux kickoff for a loss of 30 yards out-of-bounds", None, 40),  # no landing stated
    ],
)
def test_kickoff_for_a_loss(text: str, kick: int | None, back: int | None) -> None:
    row = _one(_kicks()[1], text)
    assert (row["yds_kickoff"], row["yds_kickoff_return"]) == (kick, back)


@pytest.mark.parametrize(
    ("text", "kick", "back"),
    [
        ("Billy Kemp IV returns for a loss of 39 yards to the Virg 34", 44, 7),
        ("returned by Vernell Brown for a loss of 24 yards to the MiSt 42", 52, 40),
        ("Kenneth Olugbode punt for a loss of 48 yards for a touchback", 52, 20),
        ("Alex Nance punt for a loss of 46 yards", None, 42),  # the punter's own 39, filed as the opponent's
        ("Austin Monahan punt for a loss of 35 yards", None, 50),  # the opponent's 45
        ("Chancellor Roberson punt for a loss of 1 yard downed at the SSQ 10", -1, 0),  # a shank is real
        ("Keegan Peterson punt for a loss of 38 yards", -38, 0),
        ("returned by Javier Arenas for a loss of 54 yards to the Alab 21", 3, -54),  # ambiguous: untouched
    ],
)
def test_punt_for_a_loss(text: str, kick: int | None, back: int) -> None:
    row = _one(_kicks()[1], text)
    assert (row["yds_punted"], row["yds_punt_return"]) == (kick, back)


def test_every_reread_return_ends_on_its_spot() -> None:
    """Start, kick and return add up to the end on every re-read kickoff, and no other return moves."""
    before, after = _kicks()
    moved = ~before["yds_kickoff_return"].eq_missing(after["yds_kickoff_return"])
    assert moved.sum() == 60
    rows = after.filter(moved & after["yds_kickoff"].is_not_null() & (after["start.yardsToEndzone"] >= 50))
    ends = (rows["start.yardsToEndzone"] - rows["yds_kickoff"] + rows["yds_kickoff_return"]).to_list()
    own = (100 - rows["end.yardsToEndzone"]).to_list()
    spot = rows["text"].str.extract(r"for a loss of \d+ yards? to the [^\d,]*(\d+)|yards to \D*(\d+)\.", 1).to_list()
    # end.yardsToEndzone is wrong where the stated spot is right (272510145: "to the Miss 32", filed at the 99)
    assert all(e == o or str(e) == s or str(100 - e) == s for e, o, s in zip(ends, own, spot, strict=True))
    assert after.filter(moved)["yds_kickoff_return"].drop_nulls().min() >= 0


def test_field_rules_accept_real_losses_and_keep_ambiguous_ones() -> None:
    before, after = _kicks()
    counts = {
        c: (before.filter(pl.col(c) < 0).height, _violations(after, c)) for c in ("yds_punted", "yds_kickoff_return")
    }
    assert counts == {"yds_punted": (111, 44), "yds_kickoff_return": (398, 10)}
    still = after.filter(pl.col("text").str.contains("Javier Arenas|Deangelo Peterson at the LaLaf 8"))
    assert _violations(still, "yds_punt_return") == 1  # a loss back across midfield
    assert _violations(still, "yds_punted") == 1  # a fair catch behind the line of scrimmage


def test_fumble_return_between_two_spots() -> None:
    """ "recovered by MOST ... at LU36 ... return for loss of 64 yards to the LU06" moved toward LU's goal."""
    assert _one(_plays(401757299), "recovered by MOST #7 D.Wesolak at LU36")["yds_fumble_return"] == 30


def test_pick_typed_passing_touchdown() -> None:
    row = _one(_plays(252450254), "Richard Kovalcheck pass intercepted by Eric Weddle")
    assert row["type.text"] == "Interception Return Touchdown"
    assert (row["int"], row["int_td"], row["completion"], row["pass_attempt"], row["pass_td"]) == (
        True,
        True,
        False,
        True,
        False,
    )
    assert row["yds_int_return"] == 24
    assert row["EPA"] < -5


def test_grounding_typed_sack_is_no_attempt() -> None:
    row = _one(_plays(401757284), "PENALTY TEP Intentional Grounding")
    assert (row["sack"], row["pass"], row["pass_attempt"], row["target"]) == (True, True, False, False)


def test_wiped_out_kneel_is_no_kneel() -> None:
    row = _one(_plays(400869478), "TEAM run quarterback kneel for loss of 3 yards to the Duke 36")
    assert (row["rush"], row["kneel_down"]) == (False, False)
