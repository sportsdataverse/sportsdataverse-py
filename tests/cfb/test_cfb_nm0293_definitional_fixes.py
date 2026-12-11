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
    assert snaps.filter(~pl.col("start.down").is_in([1, 2, 3, 4])).height == 0
    assert snaps.filter(pl.col("start.distance") < 0).height == 0


def test_period_zero_rows_with_no_text_are_dropped() -> None:
    assert _plays(292830166).filter(pl.col("period.number") <= 0).height == 0  # 2009: 15 such rows


def test_a_first_quarter_clock_past_15_00_reads_15_00() -> None:
    plays = _plays(262872751)  # 2006
    assert plays["start.TimeSecsRem"].max() <= 1800
    assert plays.filter(pl.col("period.number") == 1)["start.adj_TimeSecsRem"].max() <= 3600


def test_a_negative_distance_on_a_real_down_is_repaired() -> None:
    plays = _plays(400869071)  # 2016
    assert plays.filter(pl.col("start.down").is_in([1, 2, 3, 4]) & (pl.col("start.distance") < 0)).height == 0


@pytest.mark.parametrize(
    ("game_id", "passer", "text"),
    [
        (252440248, "Kellen Clemens", "OREGON drive start at 11:41 (1st), Kellen Clemens pass"),
        (252440248, "Kevin Kolb", "HOUSTON drive start at 13:22 (1st), Kevin Kolb pass"),
        (252440248, "Kellen Clemens", "1st and 10, Kellen Clemens pass"),
        (401281949, None, "pass incomplete pass"),  # 2021 doubled text: any passer name it carries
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
