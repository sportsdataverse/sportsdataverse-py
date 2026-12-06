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


# Runs ESPN typed "Penalty" (its statYardage carries the penalty): ESPN's box credits the parenthetical, unless it
# is no yardage at all
_PENALTY_TYPED = [
    # 401762442 758: statYardage 20; ESPN's box credits 10
    (
        "(01:21) Shotgun #20 A.Gray rush left for 59 yards gain (10) to the TEM00 TOUCHDOWN nullified by penalty, clock 01:12 PENALTY UNT Holding (#80 B.Tipton) 10 yards from TEM49 to UNT41",
        20,
        59,
        10,
    ),
    # 401871066 130: "(-94)" is not a run's yardage (ESPN's box keeps the 0)
    (
        "(01:52) Shotgun #11 Z.Marker rush middle for 0 yards (-94) to the NMSU03 (#13 K.Roberts-Day) PENALTY NMSU Face Mask (#13 K.Roberts-Day) 2 yards from NMSU03 to NMSU01, 1ST DOWN",
        2,
        0,
        0,
    ),
]


@pytest.mark.parametrize(("text", "stat", "gain", "expected"), _PENALTY_TYPED)
def test_a_run_espn_typed_penalty_takes_the_parenthetical(text, stat, gain, expected):
    from sportsdataverse.cfb.cfb_pbp import _credit_rush_to_spot_of_foul

    frame = pl.DataFrame(
        {"text": [text], "type.text": ["Penalty"], "rush": [True], "yds_rushed": [gain], "statYardage": [stat]}
    )
    assert _credit_rush_to_spot_of_foul(frame)["yds_rushed"].to_list() == [expected]


@pytest.mark.parametrize(("text", "stat", "gain", "expected"), _CASES)
def test_credit_is_taken_only_where_espns_stat_yardage_agrees(text, stat, gain, expected):
    from sportsdataverse.cfb.cfb_pbp import _credit_rush_to_spot_of_foul

    frame = pl.DataFrame(
        {
            "text": [text],
            "type.text": ["Rush"],
            "rush": [True],
            "yds_rushed": [gain],
            "statYardage": [stat],
            "penalty_no_play": [True],
        }
    )
    assert _credit_rush_to_spot_of_foul(frame)["yds_rushed"].to_list() == [expected]


def test_the_credited_run_keeps_its_metrics_and_its_counterfactual():
    """401752753 727 "rush right for 14 yards gain (7)": credited 7, the rush metrics describe the 7, and the penalty
    counterfactual prices the flag at the end of the 14-yard run (75 - 14 = 61)."""
    row = _plays().filter(pl.col("id").cast(pl.Int64) == 401752753727).row(0, named=True)
    assert (row["yds_rushed"], row["penalty_cf_yardsToEndzone"]) == (7, 61)
    assert row["line_yards"] + row["second_level_yards"] + row["open_field_yards"] == row["yds_rushed"]
    assert "_yds_rushed_play" not in _plays().columns


# Real 2025 catches (cfbfastR-cfb-raw): (text, ESPN statYardage, the catch's gain, yds_receiving after the step)
_CATCHES = [
    # 401752946 760: enforced from OSU42, not the catch's end (OSU00): ESPN's box credits statYardage
    (
        "(05:41) Shotgun #4 Z.Eckhaus pass complete short left to #12 L.Neal Jr. caught at OSU43, for 44 yards to the "
        "OSU00 TOUCHDOWN nullified by penalty, clock 05:40 PENALTY WSU Holding (#23 T.Leckner) 10 yards from OSU42 to "
        "WSU48",
        2,
        44,
        2,
    ),
    # 401752747 178: enforced from the catch's end: the catch stands
    (
        "(02:56) No Huddle-Shotgun #6 J.Aguilar pass complete short right to #17 C.Brazzell II caught at UK15, for 6 "
        "yards to the UK08 (#25 J.Lovett), out of bounds PENALTY UT Holding (#3 J.Van Dorselaer) 10 yards from UK08 to "
        "UK18",
        6,
        6,
        6,
    ),
]


@pytest.mark.parametrize(("text", "stat", "gain", "expected"), _CATCHES)
def test_a_catch_enforced_short_of_its_end_takes_espns_stat_yardage(text, stat, gain, expected):
    from sportsdataverse.cfb.cfb_pbp import _credit_to_spot_of_foul

    frame = pl.DataFrame(
        {
            "text": [text],
            "type.text": ["Pass Reception"],
            "rush": [False],
            "completion": [True],
            "yds_rushed": [None],
            "yds_receiving": [gain],
            "statYardage": [stat],
        },
        schema_overrides={"yds_rushed": pl.Int32, "yds_receiving": pl.Int32},
    )
    assert _credit_to_spot_of_foul(frame)["yds_receiving"].to_list() == [expected]


@pytest.mark.parametrize(
    ("fixture", "play_id", "credited"),
    [
        # "#29 L.Beebe Jr. rush right for 6 yards gain (2) to the HOW00 TOUCHDOWN nullified by penalty ... IND Holding"
        ("summary_401858439.json", 401858439370, 2),
        # "#3 T.Davis rush right for 12 yards gain (1) to the UB02 ... PENALTY CMU Holding"
        ("summary_401762858.json", 401762858478, 1),
    ],
)
def test_a_run_espn_typed_penalty_is_a_credited_rush_without_a_touchdown(fixture, play_id, credited):
    # the carry reaches the rusher box (its filter takes penalty-typed rushes), but the play stays out of
    # scrimmage_play: the team's plays, yards, first downs and series keep main's rule
    row = _processed(fixture).filter(pl.col("id").cast(pl.Int64) == play_id).row(0, named=True)
    assert (row["type.text"], row["rush"], row["scrimmage_play"], row["yds_rushed"]) == (
        "Penalty",
        True,
        False,
        credited,
    )
    assert row["rush_td"] is False


def test_a_fumbled_catch_keeps_its_gain():
    """401864550 718: "pass complete ... for 20 yards to the NIU47 fumbled ... recovered by UTEP ... return for loss of 3
    yards ... PENALTY UTEP Personal Foul ... from NIU50": statYardage (-12) carries the return, not a credit."""
    from sportsdataverse.cfb.cfb_pbp import _credit_to_spot_of_foul

    text = (
        "pass complete short right to #1 X caught at NIU35, for 20 yards to the NIU47 fumbled by #1 X recovered by UTEP "
        "#2 Y return for loss of 3 yards PENALTY UTEP Personal Foul 15 yards from NIU50 to UTEP35"
    )
    frame = pl.DataFrame(
        {
            "text": [text],
            "type.text": ["Fumble Recovery (Opponent)"],
            "rush": [False],
            "completion": [True],
            "fumble_vec": [True],
            "yds_rushed": [None],
            "yds_receiving": [20],
            "statYardage": [-12],
        },
        schema_overrides={"yds_rushed": pl.Int32, "yds_receiving": pl.Int32},
    )
    assert _credit_to_spot_of_foul(frame)["yds_receiving"].to_list() == [20]


_SNEAD = (
    "Brian Snead run for 26 yds to the Gramb 8 for a 1ST down ARKANSAS ST Penalty, Offensive Holding (Jeff Foreman) "
    "to the Gramb 24 for a 1ST down"
)


def test_a_2021_24_run_is_credited_to_the_spot_its_yard_lines_give():
    """401425418 (2022): 26-yard run from 34 to go, holding enforced back to 24 to go: (34 - 24) + 10 = 20 yards.
    ESPN's box gives Snead 57 on 12 carries, which the credited run reaches (63 with the full gain)."""
    df = _processed("summary_401425418.json")
    assert df.filter(pl.col("id").cast(pl.Int64) == 401425418101927901)["yds_rushed"].to_list() == [20]
    snead = df.filter(
        (pl.col("rush") == True)
        & ((pl.col("scrimmage_play") == True) | (pl.col("type.text") == "Penalty"))
        & pl.col("rusher_player_name").str.contains("Snead")
    )
    assert (snead.height, snead["yds_rushed"].sum()) == (12, 57)


def test_a_foul_enforced_at_the_runs_end_keeps_the_gain():
    """401309854 (2021): "Tyler Allgeier run for 4 yds to the BYU 30 BYU Penalty, Personal Foul ... to the BYU 15":
    74 to go, 85 after the 15 yards, so the run reached its end (4)."""
    df = _processed("summary_401309854.json")
    assert df.filter(pl.col("id").cast(pl.Int64) == 401309854102897901)["yds_rushed"].to_list() == [4]


@pytest.mark.parametrize(
    ("season", "penalty", "text", "expected", "end_team"),
    [
        (2022, -10, _SNEAD, 20, 2032),
        # before 2021 ESPN's box credits the full gain (2014-20 sample: the rule lost 1, won 0)
        (2020, -10, _SNEAD, 26, 2032),
        # a defensive foul is enforced at the run's end
        (2022, 10, _SNEAD, 26, 2032),
        # a fumble moves the ball, so the yard lines say nothing about the spot
        (2022, -10, _SNEAD.replace("for a 1ST down ARK", "Brian Snead fumbled, recovered by ARK"), 26, 2032),
        # the ball changed hands, so the end yard line is in the other team's frame (401520315: "turnover on downs")
        (2022, -10, _SNEAD, 26, 2755),
    ],
)
def test_the_yard_line_credit_is_gated(season, penalty, text, expected, end_team):
    from sportsdataverse.cfb.cfb_pbp import _credit_rush_to_spot_of_foul

    frame = pl.DataFrame(
        {
            "text": [text],
            "type.text": ["Rush"],
            "rush": [True],
            "yds_rushed": [26],
            "statYardage": [16],
            "season": [season],
            "start.yardsToEndzone": [34],
            "end.yardsToEndzone": [24],
            "yds_penalty": [penalty],
            "penalty_declined": [False],
            "penalty_offset": [False],
            "penalty_no_play": [False],
            "start.pos_team.id": [2032],
            "end.pos_team.id": [end_team],
        }
    )
    assert _credit_rush_to_spot_of_foul(frame)["yds_rushed"].to_list() == [expected]


@pytest.mark.parametrize(
    ("override", "expected"),
    [
        ({}, 20),
        # the real frame types the end team Int32 and the start team Int64
        ({"end.pos_team.id": pl.Series([2032], dtype=pl.Int32)}, 20),
        # 2025+ text carries the parenthetical; without it the yard lines are not read
        ({"season": [2025]}, 26),
        ({"penalty_no_play": [True]}, 26),
        ({"penalty_declined": [True]}, 26),
        ({"penalty_offset": [True]}, 26),
        # a spot 10 behind the line still counts; 11 behind is not a run's spot (401404045, a touchdown, read -12)
        ({"end.yardsToEndzone": [54]}, -10),
        ({"end.yardsToEndzone": [55]}, 26),
        ({"text": [_SNEAD.replace("for a 1ST down ARK", "for a TD ARK")]}, 26),
        ({"text": [_SNEAD.replace("Brian Snead run", "Brian Snead lateral run")]}, 26),
    ],
)
def test_the_yard_line_credit_guards(override, expected):
    from sportsdataverse.cfb.cfb_pbp import _credit_rush_to_spot_of_foul

    base = {
        "text": [_SNEAD],
        "type.text": ["Rush"],
        "rush": [True],
        "yds_rushed": pl.Series([26], dtype=pl.Int32),
        "statYardage": [16],
        "season": [2022],
        "start.yardsToEndzone": [34],
        "end.yardsToEndzone": [24],
        "yds_penalty": [-10],
        "penalty_declined": [False],
        "penalty_offset": [False],
        "penalty_no_play": [False],
        "start.pos_team.id": [2032],
        "end.pos_team.id": [2032],
    }
    frame = pl.DataFrame({**base, **override})
    assert _credit_rush_to_spot_of_foul(frame)["yds_rushed"].to_list() == [expected]
