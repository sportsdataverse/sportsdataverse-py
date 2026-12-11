"""Producer fixes for the CFB definitional findings of the validation cron (NM-0293).

Each test runs a real ESPN game (trimmed captures in ``fixtures/nm0293/``, see ``fixtures/README.md``) through the
processor and asserts the row-level definition the published ``model_pbp`` broke:

* a Penalty-typed completion that stood was a completion with ``pass`` False (99 rows);
* a fumble row whose text holds two plays was both ``rush`` and ``pass`` (12 rows);
* 2010-13 snaps filed with the try's no-down sentinel kept ``start.down`` -1 (9 rows);
* period-0 rows with no text were kept, many typed Rush or Pass (108 rows);
* a first-quarter clock over 15:00 put ``start.TimeSecsRem`` past 1,800 (10 rows);
* ESPN's negative distances on a real down were kept (49 rows);
* a 2005 preamble ("OREGON drive start at 11:41 (1st), ") or a doubled 2021 text
  ("Will Rogers pass incomplete pass complete ...") left the passer null;
* a ball carrier named "Mckneely-Harris" made every run of his a kneel, so not a scrimmage play.
"""

from __future__ import annotations

import gzip
import json
from functools import cache
from pathlib import Path

import polars as pl
import pytest

import sportsdataverse.cfb.cfb_pbp as cfb_pbp_mod
from sportsdataverse.cfb.cfb_pbp import _PASSER_PREAMBLE, CFBPlayProcess

pytestmark = pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning")

FIX = Path(__file__).parent / "fixtures" / "nm0293"  # not top level: the whole-game oracle globs that
SCRIMMAGE = (pl.col("rush") == True) | (pl.col("pass") == True)  # noqa: E712


@cache
def _plays(game_id: int) -> pl.DataFrame:
    with gzip.open(FIX / f"summary_{game_id}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame


def test_a_penalty_typed_completion_that_stood_is_a_pass() -> None:
    plays = _plays(401861968)  # 2026; "... pass complete ... PENALTY ..." typed Penalty
    stood = plays.filter((pl.col("type.text") == "Penalty") & (pl.col("completion") == True))  # noqa: E712
    assert stood.height >= 1
    assert stood["pass"].all() and stood["pass_attempt"].all()
    assert plays.filter((pl.col("completion") == True) & (pl.col("pass") != True)).height == 0  # noqa: E712


def test_a_row_holding_a_run_and_a_pass_is_the_run() -> None:
    plays = _plays(401856787)  # 2026: "... rush right ... fumbled ... (Original Play: ... pass incomplete ...)"
    assert plays.filter((pl.col("rush") == True) & (pl.col("pass") == True)).height == 0  # noqa: E712
    both = plays.filter(pl.col("text").str.contains("C.Johnson rush right for 8 yards loss", literal=True))
    assert both.height == 1 and both["rush"].item() and not both["pass"].item()


def test_a_name_holding_kneel_is_not_a_kneel() -> None:
    runs = _plays(401643788).filter(pl.col("text").str.contains("Mckneely", literal=True))  # 2024, Northwestern State
    assert runs.height >= 4
    assert not runs["kneel_down"].any() and runs["scrimmage_play"].all()
    third_and_8 = runs.filter((pl.col("start.down") == 3) & (pl.col("start.distance") >= 5))
    assert third_and_8.height >= 1 and third_and_8["passing_down"].all()


@pytest.mark.parametrize(
    ("text", "kept"),
    [
        ("OREGON drive start at 11:41 (1st), Kellen Clemens pass complete", "Kellen Clemens pass complete"),
        ("1st and 10, clock 04:00, Kellen Clemens pass", "Kellen Clemens pass"),
        ("Timeout OREGON, clock 00:15, Kellen Clemens pass", "Kellen Clemens pass"),
        ("[PUNT], Coons, Travis pass complete to Parker, Sean", "Coons, Travis pass complete to Parker, Sean"),
        ("Fake punt, Alex Wulfeck pass complete to Josh Bush", "Alex Wulfeck pass complete to Josh Bush"),
        ("4th and inches, Kellen Clemens pass", "Kellen Clemens pass"),
        # a sentence-ending timeout stops at its period: the play after it is kept
        (
            "Timeout OREGON. Kellen Clemens pass complete to Max Unger, for 5 yards",
            "Timeout OREGON. Kellen Clemens pass complete to Max Unger, for 5 yards",
        ),
        (
            "End of 1st half, clock 00:00, start of 3rd quarter, clock 15:00, Houst ball on Houst20, Kevin Kolb pass",
            "Kevin Kolb pass",
        ),
        # a timeout after the play is no preamble
        (
            "Zach Terrell pass incomplete to Corey Davis Timeout BUFFALO, clock 05:44",
            "Zach Terrell pass incomplete to Corey Davis Timeout BUFFALO, clock 05:44",
        ),
        # no preamble: a comma after a yard line or in a "Last, First" name stays
        (
            "Coons, Travis pass complete to Parker, Sean for 16 yards",
            "Coons, Travis pass complete to Parker, Sean for 16 yards",
        ),
        (
            "Jon Smith pass complete to Bob Jones for 5 yards to the Mich25, out of bounds",
            "Jon Smith pass complete to Bob Jones for 5 yards to the Mich25, out of bounds",
        ),
    ],
)
def test_the_passer_preamble_strip(text: str, kept: str) -> None:
    assert pl.Series([text]).str.replace(_PASSER_PREAMBLE, "").item() == kept


def test_no_player_name_column_holds_a_clause() -> None:
    """Guard: the passer-preamble strip stays out of the shared name cleaner every *_player_name column runs."""
    for game_id in (252440248, 252460025, 400869071, 401281949, 401643788, 401856787, 401861968):
        plays = _plays(game_id)
        for col in (c for c in plays.columns if c.endswith("_player_name") and plays[c].dtype == pl.String):
            bad = plays.filter(pl.col(col).str.contains(r"(?i)out of bounds|end of play|^(?:to|at|for|by)\b"))
            assert bad.height == 0, (game_id, col, bad[col].to_list()[:3])


def test_a_sentinel_down_on_a_snap_is_repaired() -> None:
    plays = _plays(302542097)  # 2010; eight snaps filed at down -1 / distance -1
    snaps = plays.filter(SCRIMMAGE & (pl.col("period.number") <= 4))
    # fill_null: a repair that regressed into a null down must fail here too
    assert snaps.filter(~pl.col("start.down").is_in([1, 2, 3, 4]).fill_null(False)).height == 0
    assert snaps.filter((pl.col("start.distance") < 0).fill_null(True)).height == 0


def test_period_zero_rows_with_no_text_are_dropped() -> None:
    assert _plays(292830166).filter(pl.col("period.number") <= 0).height == 0  # 2009: 15 such rows


def test_a_first_quarter_clock_past_15_00_reads_15_00() -> None:
    plays = _plays(262872751)  # 2006
    assert plays["start.TimeSecsRem"].max() <= 1800
    assert plays.filter(pl.col("period.number") == 1)["start.adj_TimeSecsRem"].max() <= 3600


def test_a_negative_distance_on_a_real_down_is_repaired() -> None:
    plays = _plays(400869071)  # 2016
    on_a_down = plays.filter(pl.col("start.down").is_in([1, 2, 3, 4]) & SCRIMMAGE)
    # a null is only right on a later down with no play ending at its spot (400869071104928401, 3rd down)
    assert on_a_down.filter((pl.col("start.distance") < 0).fill_null(pl.col("start.down") == 1)).height == 0


@pytest.mark.parametrize(
    ("game_id", "passer", "text"),
    [
        (252440248, "Kellen Clemens", "OREGON drive start at 11:41 (1st), Kellen Clemens pass"),
        (252440248, "Kevin Kolb", "HOUSTON drive start at 13:22 (1st), Kevin Kolb pass"),
        (252440248, "Kellen Clemens", "1st and 10, Kellen Clemens pass"),
        (401281949, "Will Rogers", "pass incomplete pass"),  # 2021 doubled text
    ],
)
def test_the_passer_survives_a_preamble_or_a_doubled_text(game_id: int, passer: str | None, text: str) -> None:
    rows = _plays(game_id).filter((pl.col("pass") == True) & pl.col("text").str.contains(text, literal=True))  # noqa: E712
    assert rows.height >= 1
    if passer is None:
        assert rows["passer_player_name"].null_count() == 0
        assert not rows["passer_player_name"].str.contains(r"(?i)\bpass\b|incomplete").any()
    else:
        assert rows["passer_player_name"].to_list() == [passer] * rows.height


def test_a_jersey_only_passer_stays_null() -> None:
    rows = _plays(252460025).filter(pl.col("text").str.starts_with("#7 pass"))  # 2005: no name in the text
    assert rows.height >= 1 and rows["passer_player_name"].null_count() == rows.height


# Ported from the parallel NM-0293 branch (fix/nm0293-cfb-pbp-producer): row-level pins on the same bugs, plus a
# retyped Passing Touchdown and period-0 plays that carry text.


def _play(game_id: int, play_id: int) -> dict:
    row = _plays(game_id).filter(pl.col("id").cast(pl.Int64) == play_id)
    assert row.height == 1, f"play {play_id} not found exactly once"
    return row.row(0, named=True)


def test_the_run_named_with_a_pass_carries_no_pass_columns() -> None:
    row = _play(401856787, 401856787121)  # "C.Johnson rush right ... (Original Play: ... pass incomplete"
    assert (row["rush"], row["pass"], row["completion"], row["pass_attempt"]) == (True, False, False, False)
    assert row["passer_player_name"] is None


def test_an_unreviewed_two_play_row_is_the_play_named_first() -> None:
    # 2014, typed "Fumble Recovery (Opponent)": "AJ Long run for a loss of 1 yard ... AJ Long fumbled, recovered by
    # Syrac AJ Long  AJ Long pass intercepted ..." -- no replay, the run comes first
    plays = _plays(400547746)
    assert plays.filter((pl.col("rush") == True) & (pl.col("pass") == True)).height == 0  # noqa: E712
    row = _play(400547746, 400547746102967801)
    assert (row["rush"], row["pass"], row["completion"], row["pass_attempt"]) == (True, False, False, False)


def test_the_penalty_typed_completion_names_its_passer() -> None:
    row = _play(401861968, 401861968688)
    assert row["type.text"] == "Penalty"
    assert (row["pass"], row["completion"], row["pass_attempt"]) == (True, True, True)
    assert row["passer_player_name"] == "J.Potter"


def test_a_retyped_passing_touchdown_is_a_pass() -> None:
    plays = _plays(282990235)  # 2008
    assert _play(282990235, 282990235199)["type.text"] == "Passing Touchdown"
    assert _play(282990235, 282990235199)["pass"] is True
    assert plays.filter((pl.col("completion") == True) & (pl.col("pass") != True)).height == 0  # noqa: E712


def test_no_blank_row_survives_period_zero() -> None:
    plays = _plays(292830166)
    assert plays["period.number"].min() >= 1
    assert plays.filter(pl.col("id").cast(pl.Int64) == 292830166111).height == 0
    assert plays.filter(pl.col("text").fill_null("").str.strip_chars() == "").height == 0


def test_a_period_zero_row_with_text_takes_its_neighbors_period() -> None:
    plays = pl.DataFrame(
        {
            "id": ["1", "2", "3", "4", "5"],
            "period.number": [1, 0, 0, 0, 2],
            "text": ["kickoff", "J.Doe run for 3 yds", "", "0", "punt"],
        }
    )
    out = cfb_pbp_mod._repair_period_zero(plays)
    assert out["id"].to_list() == ["1", "2", "5"]
    assert out["period.number"].to_list() == [1, 1, 2]
    assert out["period.number"].dtype == plays["period.number"].dtype
    opening = cfb_pbp_mod._repair_period_zero(pl.DataFrame({"period.number": [0, 1], "text": ["a run", "b"]}))
    assert opening["period.number"].to_list() == [1, 1]  # a game's first play takes the next one's


def test_the_opening_sentinel_snap_reads_first_and_ten() -> None:
    row = _play(302542097, 302542097001)
    assert (row["start.down"], row["start.distance"], row["start.yardsToEndzone"]) == (1, 10, 70)
    assert row["down_1"] is True


def test_the_2010_negative_distances_are_gone() -> None:
    snaps = _plays(303030030).filter(SCRIMMAGE)  # 2010: -8, -47, -11, ...
    assert snaps.height > 100
    assert snaps.filter(pl.col("start.distance") < 0).height == 0
    assert snaps.filter(pl.col("start.distance") > pl.col("start.yardsToEndzone")).height == 0
    # a first down is 10 (goal to go inside the 10); a later down with no play ending at its spot stays null
    # rather than an invented 10 (303030030104: a 3-yard run that converts a third down)
    assert snaps.filter(pl.col("start.distance").is_null() & (pl.col("start.down") == 1)).height == 0
    lost = _play(303030030, 303030030104)
    assert lost["start.distance"] is None
    assert (lost["standard_down"], lost["passing_down"]) == (None, None)  # neither, not a silent False
    # its "for a 1ST down" still converts: the series ends in a first down and the next snap starts one
    assert (lost["series_result"], lost["series_success"]) == ("First down", 1)
    assert _play(303030030, 303030030106)["new_series"] is True
    assert snaps.filter(pl.col("start.distance").is_null()).height < 10


def test_a_32_00_period_clock_reads_15_00() -> None:
    plays = _plays(303312390)  # 2010: 32:00 on the first four plays
    assert plays["start.TimeSecsRem"].max() <= 1800
    assert _play(303312390, 303312390002)["start.TimeSecsRem"] == 1800


@pytest.mark.parametrize(
    ("game_id", "play_id", "passer"),
    [
        (252440248, 252440248006, "Kevin Kolb"),  # "HOUSTON drive start at 13:22 (1st), Kevin Kolb pass"
        (252440248, 252440248010, "Kellen Clemens"),  # "OREGON drive start at 11:41 (1st), ..."
        (252440248, 252440248040, "Kellen Clemens"),  # "1st and 10, Kellen Clemens pass complete"
        (401282230, 401282230103849916, "Austin Kendall"),  # "... pass incomplete pass complete to"
    ],
)
def test_the_passer_by_play(game_id: int, play_id: int, passer: str) -> None:
    assert _play(game_id, play_id)["passer_player_name"] == passer


def test_every_2005_pass_names_its_passer() -> None:
    passes = _plays(252440248).filter(pl.col("pass") == True)  # noqa: E712
    assert passes.height > 80
    assert passes["passer_player_name"].null_count() == 0
