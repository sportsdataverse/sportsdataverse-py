"""``yds_punted`` reads the "punt for" clause's distance only where "yards"/"yds" follows it (ACC-2026-0222).

The old stage took the first number anywhere after "punt for", so a clause with no distance read the next yard
line in the text: "Team punt for no gain to the Alab 32." (282992633, Alabama @ Tennessee 2008) published 32.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb import CFBPlayProcess
from sportsdataverse.cfb.cfb_pbp import _punt_for_yards

FIX = Path(__file__).parent / "fixtures"


@pytest.mark.parametrize(
    ("text", "yards"),
    [  # real ESPN play texts from the cfb-raw corpus
        ("Britton Colquitt punt for 54 yards, returned by Javier Arenas for a loss of 5 yards", 54),
        ("Alex Weir punt for 44 yds", 44),
        ("TEAM punt for -20 yds for a SAFETY", -20),  # 401032076
        ("Team punt for no gain to the Alab 32.", 0),  # 282992633
        ("TEAM punt for no gain, punt out-of-bounds at the NMxSt 41", 0),
        ("Ben Arndt punt for no gain, returned by Chris Davis for no gain to the GaTch 29.", 0),
        ("Chancellor Roberson punt for a loss of 1 yard downed at the SSQ 10.", -1),
        ("Ricardo Chavez punt for a 1ST down", None),  # a fake: the clause states no distance
    ],
)
def test_punt_for_yards_reads_the_stated_distance(text: str, yards: int | None) -> None:
    assert pl.DataFrame({"text": [text]}).select(y=_punt_for_yards())["y"][0] == yards


@pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning")
def test_no_gain_punt_is_not_read_from_the_yard_line() -> None:
    with gzip.open(FIX / "punt_yards" / "summary_282992633_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = CFBPlayProcess(gameId=282992633, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    row = proc.plays_frame.filter(pl.col("id") == 282992633086).row(0, named=True)
    assert row["text"] == "Team punt for no gain to the Alab 32."
    assert (row["yds_punted"], row["yds_punted_source"]) == (0, "text")
