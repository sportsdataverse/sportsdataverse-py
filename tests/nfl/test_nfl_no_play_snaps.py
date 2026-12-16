"""A snap a penalty wiped out ("No Play") is no snap; its penalty and EPA stay."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl.nfl_pbp import NFLPlayProcess, _nfl_no_play

_FIXTURES = Path(__file__).parent / "fixtures"
_HOLD = "PENALTY on SF-J.Staley, Offensive Holding, 10 yards, enforced at OAK 7"


@pytest.mark.parametrize(
    ("text", "espn_type", "scoring", "season", "wiped"),
    [
        (f"A.Dixon left guard for 16 yards. {_HOLD} - No Play.", "Rush", False, 2022, True),
        (f"{_HOLD} - No Play.", "Penalty", False, 2010, True),
        # only the touchdown is taken back: "A.Dixon credited with 9-yard rush"
        (f"A.Dixon left guard for 16 yards, TOUCHDOWN NULLIFIED by Penalty. {_HOLD}.", "Rush", False, 2010, False),
        (
            f"A.Dixon left guard for 16 yards. {_HOLD}. No player announced (mic not working)",
            "Rush",
            False,
            2010,
            False,
        ),
        # the foul told before the reversal isn't told again after it
        (
            f"Pass for 9. {_HOLD} - No Play. The play was REVERSED. Pass for 4 yards.",
            "Pass Reception",
            False,
            2022,
            False,
        ),
        # the try's no-play, on the touchdown's row
        (
            f"5 yards, TOUCHDOWN. C.Santos extra point is GOOD. {_HOLD} - No Play.",
            "Passing Touchdown",
            True,
            2014,
            False,
        ),
        # a false start and the snap after it on one row, September 2012
        ("PENALTY on SD, False Start, 5 yards - No Play. R.Brown to OAK 6 for 2 yards", "Rush", False, 2012, False),
        ("R.Brown to OAK 6 for 2 yards. PENALTY on SD, False Start, 5 yards - No Play.", "Rush", False, 2022, True),
        ("A.Dixon left guard for 16 yards.", "Rush", False, 2022, False),
        (None, "Rush", False, 2004, False),
    ],
)
def test_no_play(text, espn_type, scoring, season, wiped):
    row = {"text": text, "orig_play_type": espn_type, "scoringPlay": scoring, "season": season, "end.down": 2}
    frame = pl.DataFrame([row], schema_overrides={"text": pl.String})
    assert frame.select(_nfl_no_play()).item() is wiped


def test_a_wiped_out_snap_keeps_its_penalty_and_epa():
    raw = (_FIXTURES / "kickoff_misfiled_401326517_trimmed.json.gz").read_bytes()
    proc = NFLPlayProcess(gameId=401326517)
    proc.espn_nfl_pbp(summary=json.loads(gzip.decompress(raw)))
    plays = pl.DataFrame(proc.run_processing_pipeline()["plays"], infer_schema_length=None)
    wiped = plays.filter(pl.col("penalty_no_play"))
    assert wiped["orig_play_type"].to_list() == [
        "Penalty",
        "Sack",
        "Rush",
        "Penalty",
        "Pass Incompletion",
        "Penalty",
        "Pass Reception",
    ]
    assert set(wiped["type.text"]) == {"Penalty"}
    assert (
        not wiped.select(pl.any_horizontal("scrimmage_play", "rush", "pass", "pass_attempt", "sack")).to_series().any()
    )
    assert wiped["penalty_flag"].all() and wiped["EPA"].is_not_null().all()
    assert wiped["EPA_penalty"].to_list() == wiped["EPA"].to_list()
