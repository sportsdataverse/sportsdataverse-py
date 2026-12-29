"""Field projections of ESPN 400869336 (1b2d45a4b63d) and NCAA 200562 (4b846db4e5d4).

The fixture includes every first-drive NCAA pass attempt, with the Ball
State ESPN play whose passing participant disagrees with its box score.
"""

import json
from pathlib import Path

from tools.validation.cfb_passer_trace import candidates


def test_midfield_candidate_requires_both_state_and_result():
    case = json.loads((Path(__file__).parent / "fixtures/passer_400869336.json").read_bytes())
    play, book = case["play"], case["scorebook"]
    (candidate,) = candidates(play, "Ball St.", book)
    assert (candidate["passer"], candidate["drive_number"], candidate["play_number"]) == ("NEAL, Riley", 1, 6)
    assert candidates(play, "Miami (OH)", book) == []
    assert candidates({**play, "statYardage": 2}, "Ball St.", book) == []
    pass_row = next(row for row in book["pbp"] if row["play_number"] == 6)
    pass_row["no_play"] = True
    assert candidates(play, "Ball St.", book) == []
