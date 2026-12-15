"""Pass-play flags and receiving yards on three real plays the rule got wrong (ACC-2026-0344).

Each game is a trimmed capture in ``fixtures/pass_rule_0344/`` (``tests/cfb/fixtures/README.md``) run end to end
offline:

* 401761640491 (2025): "pass intercepted by #30 D.Lunan ... fumbled by #30 D.Lunan ...
  ...", typed "Fumble Recovery (Opponent)". An interception and an attempt, never a completion;
  it was booked a completion (19 rows in the 2004-2025 release: 11 in 2005, 8 in 2025).
* 312460025139 (2011): "Carr sacked for loss of 7 yards ... fumble by Carr recovered by CAL ... for
  22 yards to the FS0 TOUCHDOWN", typed "Fumble Recovery (Opponent) Touchdown". A strip-sack is a pass
  play and a sack; it was neither (2 rows, both 2011).
* 401757309896 (2025): "pass complete ... to #89 J.Schuchts ... for 12 yards to the UTEP37 lateral to
  #6 K.Odom for 3 yards loss ...". The receiver gained 12; the lateral's "3 yards loss" was read as
  his (-3). 401012865104997705 (2018) is the same in ESPN's "lat. to" spelling (-8 for a 10-yard catch).
* 252460127047 (2005): "pass complete to Ryan Woods for 26 yards, fumbled ..., returned by Team for no
  gain". The loss / no-gain test reads the catch up to the turnover too, so the return's "no gain" is
  not the catch's (0 for a 26-yard catch).
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

# Processing a default-odds capture warns DefaultOddsWarning incidentally;
# tests/cfb/test_cfb_pbp_offline.py::test_default_odds_warn asserts it.
pytestmark = [
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning"),
    # 252460127 (2005) steps its period back once along ESPN's play order; the row read here is earlier
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.PlayOrderWarning"),
]

FIX = Path(__file__).parent / "fixtures" / "pass_rule_0344"


def _plays(game_id: int) -> pl.DataFrame:
    with gzip.open(FIX / f"summary_{game_id}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame.with_columns(pl.col("id").cast(pl.Utf8))


def _row(plays: pl.DataFrame, play_id: str, cols: list[str]) -> tuple:
    hit = plays.filter(pl.col("id") == play_id)
    assert hit.height == 1, play_id
    return hit.select(cols).row(0)


FLAGS = ["type.text", "pass", "completion", "pass_attempt", "target", "int", "sack"]


def test_pick_fumbled_by_the_returner_is_an_interception_not_a_completion() -> None:
    plays = _plays(401761640)  # Marshall @ Coastal Carolina, 2025
    assert _row(plays, "401761640491", FLAGS) == (
        "Fumble Recovery (Opponent)",
        True,
        False,  # completion
        True,  # an attempt
        True,  # a target, as every non-sack pass is
        True,  # an interception
        False,
    )
    # the same game's ``Fumble``-typed completion stays a completion: the rule reads the pick's text only
    assert _row(plays, "401761640583", FLAGS) == ("Fumble", True, True, True, True, False, False)


def test_strip_sack_returned_for_a_score_is_a_pass_and_a_sack() -> None:
    plays = _plays(312460025)  # Fresno State @ California, 2011
    assert _row(plays, "312460025139", FLAGS) == (
        "Fumble Recovery (Opponent) Touchdown",
        True,
        False,
        False,
        False,
        False,
        True,
    )


def test_a_lateral_after_the_catch_is_not_the_receivers_yards() -> None:
    plays = _plays(401757309)  # New Mexico State @ UTEP, 2025
    assert _row(plays, "401757309896", ["completion", "yds_receiving"]) == (True, 12)
    # the game's other completions, which have no lateral, read as before (pinned from the base pipeline)
    others = plays.filter((pl.col("completion") == True) & ~pl.col("text").str.contains(r"(?i)\blateral"))
    assert others.height > 10
    assert others["yds_receiving"].null_count() == 0
    assert _row(plays, "401757309896", ["yds_receiving"]) == (12,)


@pytest.mark.parametrize(
    ("game_id", "play_id", "yards"),
    [
        (401012865, "401012865104997705", 10),  # Wisconsin @ Iowa, 2018: "lat. to"
        (252460127, "252460127047", 26),  # Kent State @ Michigan State, 2005: the return's "no gain"
    ],
)
def test_the_catch_is_read_up_to_a_lateral_or_a_turnover(game_id: int, play_id: str, yards: int) -> None:
    plays = _plays(game_id)
    assert _row(plays, play_id, ["completion", "yds_receiving"]) == (True, yards)
