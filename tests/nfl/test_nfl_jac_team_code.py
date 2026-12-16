"""The 2005-2008 NFL texts write Jacksonville as "JAC"; ESPN's abbreviation is JAX (real sentences)."""

from __future__ import annotations

import pytest

from sportsdataverse.nfl.nfl_pbp import (
    _nfl_parse_penalty_spot,
    _nfl_parse_penalty_team_side,
    _nfl_parse_recovery_abbrevs,
)


@pytest.mark.parametrize("home, away, side", [("JAX", "PIT", "home"), ("HOU", "JAX", "away")])
def test_jac_is_jacksonville_in_penalties(home, away, side):
    text = "PENALTY on JAC-D.Cooper, Face Mask (5 Yards), 5 yards, enforced at JAC 38."
    row = {"text": text, "penalty_text": text, "homeTeamAbbrev": home, "awayTeamAbbrev": away}
    assert _nfl_parse_penalty_team_side(row) == side
    assert _nfl_parse_penalty_spot(row) == f"{side}:38"


def test_jac_is_jacksonville_in_fumble_recoveries():
    text = "(1:41) B.Leftwich FUMBLES (Aborted) at JAC 30, recovered by JAC-F.Taylor at JAC 22."
    assert _nfl_parse_recovery_abbrevs(text) == ["JAX"]
