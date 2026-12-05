"""A run that drew the offense's foul enforced behind its end is credited to the spot of the foul (ESPN's box)."""

from functools import lru_cache

import polars as pl
import pytest

from tests.cfb.test_cfb_text_features import _processed

pytestmark = pytest.mark.filterwarnings(
    r"ignore:CFB game \d+. no pregame spread is available:sportsdataverse.errors.DefaultOddsWarning"
)

# play id -> yds_rushed, read from the 2025 vendor text of summary_401752753.json (ESPN's box agrees)
_PINNED = {
    # "#4 M.Washington rush right for 14 yards gain (7) to the ARK39 ... PENALTY ARK Holding ... 10 yards from
    # ARK32 to ARK22": 7 to the spot of the foul, not 14
    401752753727: 7,
    # "#10 T.Green rush right for 13 yards gain (3) to the ARK45 ... PENALTY ARK Holding ...": 3
    401752753801: 3,
    # "#4 M.Washington rush left for 10 yards gain ...", no foul: unchanged
    40175275319: 10,
}


@lru_cache(maxsize=None)
def _plays() -> pl.DataFrame:
    return _processed("summary_401752753.json")


def test_rush_is_credited_to_the_spot_of_the_foul():
    rows = _plays().filter(pl.col("id").cast(pl.Int64).is_in(list(_PINNED)))
    assert {int(i): y for i, y in rows.select("id", "yds_rushed").iter_rows()} == _PINNED


# Real 2025+ texts from cfbfastR-cfb-raw: (text, ESPN statYardage, the text's gain, yds_rushed after the step)
_CASES = [
    # 401762845 322: "for 0 yards (-1)", statYardage agrees: credited (ESPN's box 37 = credited)
    (
        "(01:59) No Huddle-Shotgun #9 Q.Ashley rush left for 0 yards (-1) to the BALL34 (#32 Q.Urwiler), out of bounds "
        "PENALTY BALL Holding 10 yards from BALL34 to BALL24",
        -1,
        0,
        -1,
    ),
    # 401762869 273: the parenthetical carries the defence's return (statYardage 20): the text's gain stands
    (
        "(03:47) No Huddle-Shotgun #1 N.Kim rush right for 1 yard gain (-19) to the WMU10 fumbled by #1 N.Kim at WMU08 "
        "forced by #3 T.Hallock recovered by WMU #14 J.Peters at WMU10 #14 J.Peters return 20 yards to the WMU45 "
        "(#81 N.Devereaux) PENALTY WMU Sideline Inteference 5 yards from WMU30 to WMU25",
        20,
        1,
        1,
    ),
    # 401752887 563: a touchdown the penalty nullified (the processor's penalty_no_play is set): credited to the
    # spot, as ESPN's box (80) does
    (
        "(13:36) Shotgun #28 K.Martin rush left for 14 yards gain (3) to the UMD00 TOUCHDOWN nullified by penalty",
        3,
        14,
        3,
    ),
    # 401856817 842: a run fumbled and recovered by the offense, its foul behind the run: credited (ESPN's box 51)
    (
        "(00:33) No Huddle-Shotgun #23 M.Turner rush right for 23 yards gain (3) to the ASU01 fumbled by #23 M.Turner at ASU01 forced by #6 A.Wilson recovered by BAY #76 L.Petty at ASU01, End Of Play PENALTY BAY Holding (#46 P.Almanza) 10 yards from ASU21 to ASU31",
        3,
        23,
        3,
    ),
    # 401862693 820: a defensive foul spotted past the run (statYardage 5, ESPN's box credits 5): the gain stands
    (
        "(02:23) Shotgun #28 M.Covey rush middle for 5 yards gain (10) to the UNLV48 (#7 J.Pope; #10 T.Fulton) PENALTY "
        "UNLV Illegal Use Of Hands (#92 H.Gray) 10 yards from UNLV43 to UNLV33, 1ST DOWN",
        5,
        5,
        5,
    ),
]


@pytest.mark.parametrize(("text", "stat", "gain", "expected"), _CASES)
def test_credit_is_taken_only_where_espns_stat_yardage_agrees(text, stat, gain, expected):
    from sportsdataverse.cfb.cfb_pbp import _credit_rush_to_spot_of_foul

    frame = pl.DataFrame(
        {"text": [text], "rush": [True], "yds_rushed": [gain], "statYardage": [stat], "penalty_no_play": [True]}
    )
    assert _credit_rush_to_spot_of_foul(frame)["yds_rushed"].to_list() == [expected]
