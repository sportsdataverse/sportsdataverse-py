"""The 2024 dynamic kickoff's Shield statIds (421-427) on the Shield pbp (offline, real games).

Fixtures (``tests/fixtures/nfl_shield/README.md``): ``2025_01_CAR_JAX`` carries all three kinds -- a kick short of
the landing zone (421), two landing-zone touchbacks (422/424) and an end-zone touchback to the 35 (426/427) --
and ``2024_01_BAL_KC`` nine 2024 end-zone touchbacks to the 30 (423/425).
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import pytest

from sportsdataverse.nfl.shield_pbp import build_pbp

FIX = Path(__file__).resolve().parents[2] / "fixtures" / "nfl_shield"
FLAGS = ("kickoff_short_of_landing_zone", "kickoff_landing_zone_touchback", "kickoff_end_zone_touchback")


def _flagged(name: str) -> dict[int, tuple[int, ...]]:
    df = build_pbp(json.loads(gzip.open(FIX / f"{name}.json.gz").read()))
    return {r["play_id"]: tuple(r[f] for f in FLAGS) for r in df.to_dicts() if any(r[f] for f in FLAGS)}


def test_every_kind_on_a_2025_game():
    assert _flagged("2025_01_CAR_JAX") == {
        # C.Little kicks 50 yards from 50 to landing zone to end zone, Touchback to the CAR 20.
        2131: (0, 1, 0),
        # C.Little kicks 38 yards from JAX 35 to CAR 27, short of landing zone. PENALTY on JAX-C.Little
        2190: (1, 0, 0),
        # C.Little kicks 65 yards from JAX 35 to landing zone to end zone, Touchback to the CAR 20.
        3534: (0, 1, 0),
        # C.Little kicks 65 yards from JAX 35 to end zone, Touchback to the CAR 35.
        4082: (0, 0, 1),
    }


def test_2024_end_zone_touchbacks():
    flagged = _flagged("2024_01_BAL_KC")
    assert len(flagged) == 9
    assert set(flagged.values()) == {(0, 0, 1)}


@pytest.mark.parametrize("name", ["2015_01_DET_SD", "2002_16_STL_SEA"])
def test_zero_before_the_rule(name):
    df = build_pbp(json.loads(gzip.open(FIX / f"{name}.json.gz").read()))
    assert all(df[f].sum() == 0 for f in FLAGS)
    assert all(df[f].null_count() == 0 for f in FLAGS)
