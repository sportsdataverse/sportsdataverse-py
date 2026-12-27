"""A try that ends the first half, when the scorer also receives the second-half kickoff (ACC-2026-0632).

The touchdown's ``wp_after`` is the board before the try, built on the kickoff to come. The scorer's lead
on it is read off that kickoff's margin, which is the receiver's. The receiver is the opponent, except
where the try ends the half and the scorer receives next: its own margin was then read as the opponent's,
so a team up 38-3 stood 38 points down before its kick, and a made extra point moved win probability by up to 75
points.

Offline, on captures in ``fixtures/half_end_try/`` (the ``trimmed`` form, from
``cfbfastR-cfb-raw/cfb/json/raw/<id>.json``).
"""

from __future__ import annotations

import gzip
import json
from functools import cache
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

# Processing a default-odds capture warns DefaultOddsWarning incidentally;
# tests/cfb/test_cfb_pbp_offline.py::test_default_odds_warn asserts it.
pytestmark = pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning")

FIX = Path(__file__).parent / "fixtures" / "half_end_try"
TRIES = ["Extra Point Good", "Extra Point Missed", "Two-Point Conversion Good", "Two-Point Conversion Missed"]

#: game_id -> (the try's wp_before, its wp_after); released before the fix: 0.102, 0.153, 0.258 to the same wp_after
HALF_END = {
    312670135: (0.8505, 0.8537),
    302960167: (0.7744, 0.7767),
    292830166: (0.7021, 0.7051),
}


@cache
def _plays(game_id: int) -> pl.DataFrame:
    with gzip.open(FIX / f"{game_id}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return proc.plays_frame.sort("game_play_number").with_row_index("i")


def _tries_before_own_kickoff(plays: pl.DataFrame) -> list[tuple[dict, dict, dict]]:
    """(touchdown, try, kickoff) wherever the scorer is the team that receives the kickoff after its try."""
    rows = [r for r in plays.to_dicts() if r["type.text"] not in ("Timeout", "End Period", "End of Half")]
    return [
        (td, attempt, kick)
        for td, attempt, kick in zip(rows, rows[1:], rows[2:])
        if attempt["type.text"] in TRIES
        and "Kickoff" in kick["type.text"]
        and kick["start.pos_team.id"] == attempt["start.pos_team.id"]
    ]


@pytest.mark.parametrize("game_id", sorted(HALF_END))
def test_a_try_that_ends_the_half_before_the_scorers_own_kickoff(game_id):
    found = _tries_before_own_kickoff(_plays(game_id))
    assert len(found) == 1  # one per capture, or the case is not in it
    td, attempt, kick = found[0]
    before, after = HALF_END[game_id]
    assert attempt["wp_before"] == pytest.approx(before, abs=0.002)
    assert attempt["wp_after"] == pytest.approx(after, abs=0.002)
    # one board: the touchdown hands to the try, and the try to the kickoff, both in the scorer's view
    assert td["home_wp_after"] == pytest.approx(attempt["home_wp_before"], abs=1e-6)
    assert attempt["wp_after"] == pytest.approx(kick["wp_before"], abs=0.02)
    assert attempt["wp_after_naive"] - attempt["wp_before_naive"] == pytest.approx(0, abs=0.02)


@pytest.mark.parametrize("game_id", sorted(HALF_END))
def test_no_try_of_the_first_three_quarters_swings(game_id):
    # the half-ending one, and the ones the opponent receives after, whose sign is unchanged
    tries = _plays(game_id).filter(pl.col("type.text").is_in(TRIES), pl.col("period") <= 3)
    assert tries.height >= 4
    assert tries["wpa"].abs().max() < 0.1
