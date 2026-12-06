"""``kickoff_oob`` / ``punt_oob``: the kick went out, not its returner and not a penalty named for out of bounds.

Real ESPN texts from cfbfastR-cfb-raw (game id, play id), read through the processor's own rule.
"""

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import _kick_went_out

_CASES = [
    # 401856802 360: a fair catch; the "Blocking Out Of Bounds" is a penalty name
    (
        "(01:49) #38 D.Sparks punt 51 yards to the WVU15 fair catch by #3 M.Sieg at WVU15 PENALTY UVA Illegal Formation "
        "declined UVA Blocking Out Of Bounds (#7 J.Persinger) 15 yards from WVU15 to WVU30",
        False,
    ),
    # 401869932 166
    (
        "(14:53) #90 D.Vuckovic punt 46 yards to the UL14 fair catch by #11 B.Gordon Jr. at UL14 PENALTY UL Blocking Out "
        "Of Bounds (#34 J.Reed) 7 yards from UL14 to UL07",
        False,
    ),
    # 401752900 461: the punt did go out; "Return From Out Of Bounds" is not a returner stepping out
    (
        "#49 W.Karoll punt 43 yards to the OSU26, out of bounds at OSU26 PENALTY UCLA Return From Out Of Bounds 5 yards "
        "from OSU26 to OSU31",
        True,
    ),
    # 400547641 104885103: the kick went out, and the penalty named for it stays a kick out of bounds
    (
        "Puyol, Bobby kickoff 62 yards to the BYU3, out-of-bounds, PENALTY UCONN kickoff out of bounds 5 yards to the "
        "UCONN30, NO PLAY.",
        True,
    ),
]


@pytest.mark.parametrize(("text", "expected"), _CASES)
def test_the_kick_went_out(text, expected):
    frame = pl.DataFrame({"text": [text], "kick": [True]})
    assert frame.select(_kick_went_out(pl.col("kick") == True))[0, 0] is expected
