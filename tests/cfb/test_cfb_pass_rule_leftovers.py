"""Kick and fumble returns the field contradicts, and four play flags ESPN's type hides.

``kick_rows.parquet`` holds 643 rows of the ``espn_cfb_pbp`` release (2004-26, read 2026-12-15): every punt and
kickoff whose text or yardage states a loss on the kick, every kickoff return for a loss and every punt return
that lost 15 yards or more, with where the receiver snaps next (``next_start``). The eight summaries are
``trimmed`` captures (fixtures/README.md).
"""

from __future__ import annotations

import functools
import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess, _fumble_return_by_spots, _unmirror_kick_landings
from tools.validation.checks import definitional

FIX = Path(__file__).parent / "fixtures" / "pass_rule_leftovers"
pytestmark = pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning")


@functools.cache
def _kicks() -> tuple[pl.DataFrame, pl.DataFrame]:
    rows = pl.read_parquet(FIX / "kick_rows.parquet")
    return rows, _unmirror_kick_landings(rows, pl.col("next_start"))


@functools.cache
def _plays(game_id: int) -> pl.DataFrame:
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=json.loads(gzip.decompress((FIX / f"summary_{game_id}_trimmed.json.gz").read_bytes())))
    return pl.DataFrame(proc.run_processing_pipeline()["plays"], infer_schema_length=None)


def _one(df: pl.DataFrame, text: str) -> dict:
    rows = df.filter(pl.col("text").str.contains(text, literal=True))
    assert rows.height == 1, (text, rows.height)
    return rows.row(0, named=True)


def _violations(df: pl.DataFrame, rule: str) -> int:
    return df.filter(next(r for r in definitional.RULES["cfb_pbp"] if r.name == rule).violation).height


@pytest.mark.parametrize(
    ("text", "kick", "back"),
    [
        ("Jason Robbins kickoff for a loss of 34 yards", 64, 19),  # to the Temple 1, back to the Temple 20
        ("Jamari Gilbert return for a loss of 87 yards to the InWrd 13", 65, 13),  # no length stated
        ("Terrell Allen for a loss of 7 yards to the SFla 14", 58, 7),  # Pitt's ball at its own 14 next
        ("Parrott for a loss of 12 yards", 57, 72),  # Missouri's 20, the kicking side's ball next
        ("Dorien Bryant for a loss of 75 yards to the Prdue 23", 63, None),  # snapped at the 22: no witness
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
        ("Alex Nance punt for a loss of 46 yards", None, None),  # the punter's own 39, filed as the opponent's
        ("Austin Monahan punt for a loss of 35 yards", None, None),  # the opponent's 45; no snap of the receiver's next
        ("Jake Kilroy punt for a loss of 1 yard punt out-of-bounds at the KentS 17", -1, 0),  # a shank is real
        ("Keegan Peterson punt for a loss of 38 yards", -38, 0),
        ("returned by Javier Arenas for a loss of 54 yards to the Alab 21", 3, -54),  # ambiguous: untouched
    ],
)
def test_punt_for_a_loss(text: str, kick: int | None, back: int) -> None:
    row = _one(_kicks()[1], text)
    assert (row["yds_punted"], row["yds_punt_return"]) == (kick, back)


def test_every_reread_return_ends_where_the_receiver_snaps() -> None:
    """The lengths add up on both sides of the field; the next snap says which, and without one there is no return."""
    before, after = _kicks()
    moved = ~before["yds_kickoff_return"].eq_missing(after["yds_kickoff_return"])
    assert (moved.sum(), after.filter(moved)["yds_kickoff_return"].null_count()) == (60, 23)
    rows = after.filter(moved & after["yds_kickoff_return"].is_not_null())
    known = rows.filter(pl.col("yds_kickoff").is_not_null())
    ends = known["start.yardsToEndzone"] - known["yds_kickoff"] + known["yds_kickoff_return"]
    assert known.height == 36 and (ends == 100 - known["next_start"]).all()
    assert rows["yds_kickoff_return"].min() >= 0


def test_pipeline_rereads_kicks_and_reads_the_returns_own_loss() -> None:
    kick = _one(_plays(252600218), "Jason Robbins kickoff for a loss of 34 yards")
    assert (kick["yds_kickoff"], kick["yds_kickoff_return"]) == (64, 19)
    # "punt for a loss of 8 yards, returned by Ryne Robinson for a loss of 56 yards to the MiaOh 24"
    punt = _one(_plays(262522509), "Jared Armstrong punt for a loss of 8 yards")
    assert (punt["yds_punted"], punt["yds_punt_return"]) == (52, 4)


def test_loss_rules_accept_real_losses_and_keep_ambiguous_ones() -> None:
    before, after = _kicks()
    counts = {
        c: (before.filter(pl.col(c) < 0).height, _violations(after, f"{c}_loss"))
        for c in ("yds_punted", "yds_kickoff_return")
    }
    assert counts == {"yds_punted": (111, 51), "yds_kickoff_return": (398, 24)}
    for text, rule in (
        ("returned by Javier Arenas for a loss of 54 yards", "yds_punt_return_loss"),  # back across midfield
        ("Jalen Moss returns for a loss of 16 yards to the FRES 42", "yds_punt_return_loss"),  # from the 43
        ("fair catch by Deangelo Peterson at the LaLaf 8", "yds_punted_loss"),  # a catch behind the line
        ("Michael Dickson punt for a loss of 20 yards", "yds_punted_loss"),  # filed at the opponent's 3
    ):
        assert _violations(after.filter(pl.col("text").str.contains(text, literal=True)), rule) == 1, text
    # Troy's ball at Florida Atlantic's 4 next: the punt did come back 38 yards
    real = after.filter(pl.col("text").str.contains("Keegan Peterson punt for a loss of 38 yards"))
    assert (real.height, _violations(real, "yds_punted_loss")) == (1, 0)


def test_fumble_loss_rule_and_fixed_bounds() -> None:
    # 401015051 to the FlaIn 14, 401858221 "return for -55 yds" to the 3, and a length past the field
    rows = pl.DataFrame({"yds_fumble_return": [-10, -55, 101], "end.yardsToEndzone": [86, 97, 50]})
    assert _violations(rows, "yds_fumble_return_loss") == 1
    assert _violations(rows, "yds_fumble_return_range") == 1
    # the bounds need no other column
    assert next(r for r in definitional.RULES["cfb_pbp"] if r.name == "yds_punted_range").columns == ("yds_punted",)


def test_a_twenty_character_name_keeps_its_loss() -> None:
    """252532305: "returned by Jerome Touchstone for a loss of 3 yards" was null, its name longer than the window."""
    assert _one(_plays(252532305), "returned by Jerome Touchstone for a loss of 3 yards")["yds_punt_return"] == -3


@pytest.mark.parametrize(
    ("text", "gain"),
    [
        ("recovered by UTEP #1 A.Bee at NIU47 #1 A.Bee return for loss of 16 yards to the NIU31", 16),
        ("recovered by NIU #1 A.Bee at NIU47 #1 A.Bee return for loss of 16 yards to the NIU31", None),
        # the school's nickname and an abbreviation that extends the side's name no team
        ("recovered by Hokies #1 T.Flowers at VT36 #1 T.Flowers return 9 yards to the VT40", None),
        ("recovered by GSU #1 A.Bee at GS 09 #1 A.Bee return 3 yards to the GS 15", None),
        # two recoveries: the spots are the second one's
        (
            "recovered by UTEP #1 A.Bee at UTEP20. fumbled by #1 A.Bee recovered by NIU #3 C.Dee at NIU47 #3 C.Dee "
            "return 5 yards to the NIU31",
            -16,
        ),
    ],
)
def test_fumble_spots_need_a_named_team(text: str, gain: int | None) -> None:
    assert pl.DataFrame({"text": [text]}).select(_fumble_return_by_spots()).item() == gain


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


def test_pick_typed_passing_touchdown_that_scored_nothing() -> None:
    row = _one(_plays(252460228), "Reggie McNeal pass intercepted by Sergio Gilliam")
    assert (row["type.text"], row["int_td"], row["pass_td"]) == ("Interception Return", False, False)


def test_grounding_typed_sack_is_no_attempt() -> None:
    row = _one(_plays(401757284), "PENALTY TEP Intentional Grounding")
    assert (row["sack"], row["pass"], row["pass_attempt"], row["target"]) == (True, True, False, False)


def test_wiped_out_kneel_is_no_kneel() -> None:
    row = _one(_plays(400869478), "TEAM run quarterback kneel for loss of 3 yards to the Duke 36")
    assert (row["rush"], row["kneel_down"]) == (False, False)
