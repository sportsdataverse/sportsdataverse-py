"""How Yahoo, CBS, Fox and stats.ncaa.org word a play, read by the parser every source goes through.

Each row is a real play's text and the type its adapter gives it, from the first and the last season that source
words the form that way (Yahoo 2016-26, CBS 2018-26, Fox 2017-26, NCAA 2013-26). They are written over plain runs of one stored
ESPN game (401628424), so the wording is the only thing under test.
"""

import gzip
import json
from functools import lru_cache
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cbs_pbp.to_espn_summary import _espn_type_id
from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from sportsdataverse.football.cbs_common import _as_ruled
from sportsdataverse.football.fox_common import _classify

pytestmark = pytest.mark.filterwarnings(
    r"ignore:CFB game \d+. no pregame (spread|total) is available:sportsdataverse.errors.DefaultOddsWarning"
)
GAME = Path(__file__).parent / "fixtures" / "play_text_forms" / "summary_401628424_trimmed.json.gz"

RUN_TD, PASS_TD, PUNT, CATCH = "Rushing Touchdown", "Passing Touchdown", "Punt", "Pass Reception"
OWN, LOST, KICK = "Fumble Recovery (Own)", "Fumble Recovery (Opponent)", "Kickoff"
TYPE_IDS = {
    RUN_TD: "68",
    PASS_TD: "67",
    PUNT: "52",
    CATCH: "24",
    OWN: "9",
    LOST: "29",
    KICK: "53",
    "Rush": "5",
    "Sack": "7",
    "Pass Incompletion": "3",
    "Penalty": "8",
    "Safety": "20",
    "Interception Return Touchdown": "36",
}

PLAYS = [
    # Yahoo
    (
        "ncaaf.p.225942 rushed up the middle for 7 yard loss. ncaaf.p.225942 fumbled. ncaaf.p.225942 recovered fumble "
        "for no gain",
        OWN,
        {"rush": True, "yds_rushed": -7},
    ),
    (
        "John White rushed for 6 yard gain. John White fumbled. Shaq Leaks recovered fumble for no gain",
        LOST,
        {"rush": True, "yds_rushed": 6},
    ),
    (
        "Gunner Stockton rushed for no gain. Gunner Stockton fumbled. Bryson Eason recovered fumble for no gain",
        LOST,
        {"rush": True, "yds_rushed": 0},
    ),
    (
        "ncaaf.p.239138 rushed up the middle for 9 yard touchdown (ncaaf.p.234795 made PAT)",
        RUN_TD,
        {"yds_rushed": 9, "xp_made": True},
    ),
    (
        "Jaquari Lewis rushed for 1 yard touchdown (Carter Everett made PAT)",
        RUN_TD,
        {"yds_rushed": 1, "xp_made": True},
    ),
    (
        "Skyler Locklear passed to Isaiah Myers for 72 yard touchdown (Stewart McDonald missed PAT)",
        PASS_TD,
        {"completion": True, "yds_receiving": 72, "xp_attempt": True, "xp_made": False},
    ),
    (
        "Landon Varnes passed to Reed Jesiolowski for 2 yard gain. Reed Jesiolowski fumbled. Reed Jesiolowski "
        "recovered fumble for no gain",
        OWN,
        {"pass_attempt": True, "completion": True, "yds_receiving": 2},
    ),
    ("Dylan Joyce punted for 53 yards. Isaiah Spencer returned punt for 4 yards", PUNT, {"yds_punted": 53}),
    ("Jaxson Dunn punted for 57 yards, no return", PUNT, {"yds_punted": 57}),
    # CBS
    ("C.Grace punts 45 yards from ARKS 25 out of bounds at the BAMA 30.", PUNT, {"yds_punted": 45}),
    (
        "D.Lock complete to J.Johnson. J.Johnson to TEN 33 FUMBLES (B.Buchanan). B.Buchanan to TEN 37 for no gain.",
        LOST,
        {"completion": True, "passer_player_name": "D.Lock", "receiver_player_name": "J.Johnson"},
    ),
    (
        "J.White rushed for -7 yards. J.White FUMBLES forced by. Fumble RECOVERED by LT-T.Rogers at LT 44. Tackled by "
        "USM at LT 44.",
        LOST,
        {"rush": True, "yds_rushed": -7},
    ),
    (
        "C.Snyder pass complete. Catch made by O.Singleton for 44 yards. Tackled by OHI at OHI 25. PENALTY on OHI-OHI "
        "Defensive Pass Interference 15 yards declined.",
        CATCH,
        {"completion": True, "yds_receiving": 44},
    ),
    # Fox
    (
        "B.Wimbush complete to E.St.Brown. E.St.Brown runs 5 yards for a touchdown. J.Yoon extra point is GOOD.",
        PASS_TD,
        {"passer_player_name": "B.Wimbush", "receiver_player_name": "E.St.Brown", "xp_made": True},
    ),
    (
        "S.Locklear pass complete. Catch made by I.Myers for 72 yards. TOUCHDOWN. S.McDonald extra point is no good.",
        PASS_TD,
        {"passer_player_name": "S.Locklear", "yds_receiving": 72, "xp_attempt": True, "xp_made": False},
    ),
    (
        "D.Pierce rushed to USF End Zone for 7 yards. D.Pierce for 7 yards, TOUCHDOWN. C.Howard extra point is GOOD.",
        RUN_TD,
        {"yds_rushed": 7, "xp_made": True},
    ),
    (
        "J.Dunn punts 57 yards to MTU 5, Center-P.Stone. Downed by M.McClenton.",
        PUNT,
        {"yds_punted": 57},
    ),
    (
        "K.Eleby scrambles, runs ob at BYU 48 for 6 yards.",
        "Rush",
        {"rush": True, "rusher_player_name": "K.Eleby"},
    ),
    (
        "A.Chiles pass left complete. Catch made by A.Honig for 32 yards. TOUCHDOWN. J.Kleather extra point is GOOD.",
        PASS_TD,
        {"passer_player_name": "A.Chiles", "yds_receiving": 32},
    ),
    (
        "J.McCarthy pass complete to RUT End Zone. Catch made by D.Edwards at RUT End Zone. Gain of 14 yards. "
        "D.Edwards for 14 yards, TOUCHDOWN. J.Turner extra point is GOOD.",
        PASS_TD,
        {"passer_player_name": "J.McCarthy", "receiver_player_name": "D.Edwards"},
    ),
    (
        "N.Sheppard rushed for 3 yards. TOUCHDOWN. T.Pelino extra point is GOOD.",
        "Rushing Touchdown",
        {"rush": True, "xp_made": True, "xp_kicker_player_name": "T.Pelino"},
    ),
    (
        "A.Armenta pass INTERCEPTED at ULM 32. Intercepted by B.Greil at ULM 32. TOUCHDOWN. C.Van Andel extra point is "
        "GOOD.",
        "Interception Return Touchdown",
        {"int": True, "xp_kicker_player_name": "C.Van Andel"},
    ),
    # the run after the recovery is not the play
    (
        "W.Rogers FUMBLES (aborted). Fumble RECOVERED by WAS-W.Rogers at WST 22. W.Rogers rushed for -5 yards.",
        "Fumble Recovery (Own)",
        {"rush": False, "rusher_player_name": None},
    ),
    # a catch, then laterals worded as runs: the throw comes first
    (
        "T.DeVito pass complete to ILL 29. Catch made by C.Washington at ILL 29. Gain of 17 yards. Lateral to "
        "I.Williams to ILL 46 for yards. I.Williams rushed lateral to ILL 46 for 2 yards. Lateral to T.Reiman to ILL "
        "45 for yards. T.Reiman rushed lateral to ILL 46 for 2 yards. Lateral to T.DeVito to ILL 47 for yards. "
        "T.DeVito rushed lateral to ILL 47 for 2 yards. T.DeVito FUMBLES. Fumble RECOVERED by MSST-M.Banks",
        "Fumble Recovery (Opponent)",
        {"pass": True, "rush": False, "completion": True, "passer_player_name": "T.DeVito"},
    ),
    # stats.ncaa.org
    (
        "JIMMERSON, A. rush up middle for 5 yards to the USM9, fumble forced by POOLE,JaBoree, fumble by JIMMERSON, A. "
        "recovered by USM POOLE,JaBoree at USM9.",
        LOST,
        {"rush": True, "yds_rushed": 5},
    ),
    (
        "HOWARD, Keon rush scramble for 4 yards to the UTEP11, fumble forced by JONES, Alvin, fumble by HOWARD, Keon "
        "recovered by UTEP LOGAN, Sky at UTEP9, QB hurry by JACKSON, Julian.",
        LOST,
        {"rush": True, "yds_rushed": 4},
    ),
    (
        "(15:00) Sappington,Atticus kickoff 65 yards to the OSU00, Touchback.",
        KICK,
        {"kickoff_player_name": "Sappington,Atticus"},
    ),
]


CAUGHT = {"type.text": "Safety", "pass": True, "pass_attempt": True, "completion": True, "sack": False, "rush": False}
THROWN = {"type.text": "Pass Incompletion", "pass_attempt": True, "completion": False, "sack": False}
SACKED = {"pass": True, "pass_attempt": False, "completion": False, "sack": True}
RAN = {"type.text": "Safety", "rush": True, "pass": False, "pass_attempt": False, "completion": False}
NO_PLAY = {"pass": False, "pass_attempt": False, "completion": False}

#: Plays that end in a safety. Only a catch is a completion (the oldest and newest season of each wording).
SAFETIES = [
    # stats.ncaa.org
    (
        "D. Washington pass complete to M. Vaughn for loss of 1 yard to the ODU0 (LikelyKilgo), Kilgo safety, "
        "clock 12:09.",
        CATCH,
        {**CAUGHT, "yds_receiving": -1},
    ),
    (
        "Adrian Martinez pass complete to Adrian Martinez for loss of 11 yards to the NEB0, PENALTY NEB illegal "
        "forward pass 0 yards to the NEB0, TEAM safety, clock 04:03.",
        CATCH,
        {**CAUGHT, "yds_receiving": -11},
    ),
    (
        "(01:51) No Huddle-Shotgun Eget,Walker pass complete short right to Radcliffe,Lamar caught at SJSU00, for 6 "
        "yards loss to the SJSU00 (Zdroik,Payton). Zdroik,Payton SAFETY, clock 01:43.",
        CATCH,
        {**CAUGHT, "yds_receiving": -6},
    ),
    (
        "Webb, Davis pass incomplete (Wyatt, R.), PENALTY TTU intentional grounding (Webb, Davis) 5 yards to the "
        "TTU0, Wyatt, R. safety, clock 06:20.",
        "Pass Incompletion",
        THROWN,
    ),
    (
        "(11:43) Shotgun Richter,John Alan pass incomplete short middle thrown to TOL06 QB hurried by Evans,Cornell "
        "and Vessah,Sedrick. Buffalo SAFETY, clock 11:37 PENALTY TOL Intentional Grounding (Richter,John Alan).",
        "Pass Incompletion",
        THROWN,
    ),
    (
        "Petty, Bryce sacked for loss of 1 yard to the BU0 (Alexander, D.), team safety, clock 13:22.",
        "Sack",
        {**SACKED, "type.text": "Sack"},
    ),
    (
        "(07:16) Shotgun Lausch,Jack sacked for loss of 6 yards to the NU00 (Llewellyn,Max). Llewellyn,Max SAFETY, "
        "clock 07:07.",
        "Sack",
        {**SACKED, "type.text": "Sack"},
    ),
    ("Team rush for loss of 4 yards to the MS0, TEAM safety, clock 05:26.", "Rush", RAN),
    (
        "(04:10) Shotgun Fuller,Matt rush middle for 1 yard loss to the USC00 (Strong,Markus). Strong,Markus SAFETY, "
        "clock 04:22.",
        "Rush",
        RAN,
    ),
    (
        "FINE, Mason pass complete to SMILEY, Turner for 30 yards to the NT32, out-of-bounds, PENALTY NT holding "
        "(MURRAY, Jordan) 2 yards to the NT0, NO PLAY, TEAM safety, clock 04:02.",
        "Penalty",
        NO_PLAY,
    ),
    # ESPN types most of these "Safety" itself
    (
        "Donovan Porterie pass complete to James Wright for a loss of 4 yards to the NMex 0, tackled by Weston Johnson "
        "and Mitch Unrein for a SAFETY.",
        "Safety",
        {**CAUGHT, "yds_receiving": -4},
    ),
    (
        "Keytaon Thompson pass complete for a SAFETY to Lindell Stone for a loss of 3 yards for a SAFETY VIRGINIA "
        "Penalty, substitution infraction ( Yards) declined",
        "Safety",
        CAUGHT,
    ),
    ("Hunter Watson pass incomplete to Jay Ducker for a SAFETY", "Safety", {"completion": False, "sack": False}),
    # CBS, Fox
    (
        "C.Cunningham pass complete to MTS End Zone. Catch made by D.Bracy at MTS End Zone. Gain of -6 yards. Tackled "
        "by X.Cokley at MTS End Zone. SAFETY.",
        "Safety",
        CAUGHT,
    ),
    (
        "K.Minchey pass complete. Catch made by W.Rodriguez for 0 yards. Tackled by C.Dooley at UK 20. PENALTY on "
        "UK-L.Heard Offensive Holding 10 yards accepted. SAFETY.",
        "Safety",
        {"completion": False, "sack": False},
    ),
    # no gain stated: the play's end is the free kick's spot, not the catch's
    (
        "C.Cunningham pass complete to MTS End Zone. Catch made by D.Bracy at MTS End Zone. Tackled by X.Cokley at "
        "MTS End Zone. SAFETY.",
        "Safety",
        {**CAUGHT, "statYardage": 0},
    ),
    (
        "K.Thompson complete to L.Stone. L.Stone to UVA End Zone for -3 yards (B.Norman). to UVA End Zone for -3 yards "
        "safety. Team penalty on UVA 12 players declined.",
        "Safety",
        CAUGHT,
    ),
    # Yahoo
    (
        "Ben Gulbranson passed to Marcus Brown for 1 yard loss, tackled by Faletau Satuala. Safety",
        "Safety",
        {**CAUGHT, "yds_receiving": -1},
    ),
    ("ncaaf.p.225711 passed to ncaaf.p.225710 to the right for 5 yard loss. Safety", "Safety", CAUGHT),
    (
        "ncaaf.p.268794 passed to Yo'Heinz Tyler down the middle for 3 yard gain. Ball St. committed 1 yard penalty "
        "(Illegal Forward Pass). Safety",
        "Safety",
        CAUGHT,
    ),
    (
        "Kenny Minchey passed to Willie Rodriguez for no gain, tackled by Cam Dooley. Kentucky committed 8 yard penalty "
        "(Holding). Safety",
        "Safety",
        {"pass": False, "completion": False, "target": False},
    ),
    # CBS, whose last "for no gain" is the foul's
    (
        "A.Martinez complete to A.Martinez. A.Martinez to NEB End Zone for -11 yards. Penalty on NEB A.Martinez Illegal "
        "Procedure 0 yards enforced at NEB End Zone. to NEB End Zone for no gain safety.",
        "Safety",
        {**CAUGHT, "yds_receiving": -11},
    ),
    (
        "Austin Smith incomplete pass. East. Michigan committed 7 yard penalty (Holding). Safety",
        "Safety",
        {"completion": False},
    ),
    # Fox, which lists 99 yards for these laterals (401309555)
    (
        "D.Plitt pass complete to BALL End Zone. Catch made by Y.Tyler at BALL End Zone. Gain of -1 yards. Lateral to "
        "J.Hall to BALL End Zone for yards. SAFETY. Lateral to W.Jones to BALL 12 for yards. Tackled by TOL at BALL 1.",
        "Safety",
        {**CAUGHT, "yds_receiving": None},
    ),
    # made up: a declined foul leaves the catch alone, a nullified play has none
    (
        "J.Smith pass complete to K.Jones for a loss of 2 yards for a SAFETY. PENALTY UTSA holding declined.",
        "Safety",
        CAUGHT,
    ),
    (
        "K.Minchey pass complete. Catch made by W.Rodriguez for 0 yards. PENALTY on UK-UK Ineligible Downfield Pass 5 "
        "yards declined. PENALTY on UK-L.Heard Offensive Holding 1 yards accepted. SAFETY.",
        "Safety",
        {"completion": False},
    ),
    (
        "J.Smith pass complete to K.Jones for a loss of 2 yards for a SAFETY, PENALTY UTSA holding 1 yard accepted, "
        "PENALTY UTEP offside declined",
        "Safety",
        {"completion": False},
    ),
    (
        "J.Ogle pass complete. Catch made by T.Chopper for -8 yards. Tackled by J.Jones at MURR End Zone. SAFETY. "
        "PENALTY on GAST-J.Jones Personal Foul 15 yards accepted.",
        "Safety",
        CAUGHT,
    ),
    (
        "J.Smith pass complete to K.Jones for a loss of 2 yards for a SAFETY, nullified by penalty (UTSA offside).",
        "Safety",
        {"completion": False},
    ),
    # no catch, and the type is "Safety" all the same
    (
        "Chris Rix sacked by Adalius Thomas for a loss of 4 yards for a SAFETY.",
        "Safety",
        {**SACKED, "type.text": "Safety"},
    ),
    (
        "Bogenschutz crossing pass complete to Thomas Jr. for 6 yards to the UTSA7 (Elliott), PENALTY UTSA holding "
        "(Anzaldua) 1 yards to the UTSA0, NO PLAY, Team safety, clock 04:25. for a SAFETY",
        "Safety",
        NO_PLAY,
    ),
    (
        "T.Bell pass incomplete short right thrown to DELA10. Middle Tenn. SAFETY, clock 03:25. The previous play is "
        "under review. PLAY OVERTURNED. (Original Play: T.Bell pass complete short right to K.Jones for 2 yards loss)",
        "Safety",
        {"completion": False},
    ),
]


@lru_cache(maxsize=2)
def _frame(safeties: bool = False) -> pl.DataFrame:
    plays = SAFETIES if safeties else PLAYS
    summary = json.loads(gzip.decompress(GAME.read_bytes()))
    rows = [
        p
        for d in summary["drives"]["previous"]
        for p in d["plays"][1:-1]
        if p.get("type", {}).get("text") in ("Rush", "Pass Reception") and not p.get("scoringPlay")
    ][::2]
    assert len(rows) >= len(plays)
    for row, (text, kind, _) in zip(rows, plays):
        row["text"], row["type"] = text, {**row["type"], "id": TYPE_IDS[kind], "text": kind}
        if safeties:
            row["statYardage"] = 99 if "Lateral to" in text else 0
    proc = CFBPlayProcess(gameId=401628424, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame


@pytest.mark.parametrize(("text", "kind", "want"), PLAYS, ids=[p[0][:45] for p in PLAYS])
def test_the_words_are_read(text, kind, want):
    row = _frame().filter(pl.col("text") == text)
    assert row.height == 1
    assert row.select(list(want)).to_dicts()[0] == want


@pytest.mark.parametrize(("text", "kind", "want"), SAFETIES, ids=[p[0][:45] for p in SAFETIES])
def test_only_a_catch_that_ends_in_a_safety_is_a_completion(text, kind, want):
    row = _frame(safeties=True).filter(pl.col("text") == text)
    assert row.height == 1
    assert row.select(list(want)).to_dicts()[0] == want


def test_a_cbs_sack_coded_incomplete_is_a_sack():
    sack = "J.Salopek steps back to pass. J.Salopek sacked at WMC 18 for -5 yards (A.Brule)"
    assert _espn_type_id(["IncompletePass"], None, False, sack) == "7"
    assert _espn_type_id(["IncompletePass"], None, False, "K.Hansen incomplete. Intended for V.Jefferson.") == "3"


def test_a_cbs_play_restated_after_a_review_drops_the_reversed_call():
    stands = "E.Williams steps back to pass. Pass incomplete intended for D.Quarterman."
    note = "The Replay Official reviewed the pass completion and the play was "
    caught = "E.Williams pass complete. Catch made by D.Quarterman for 12 yards. Tackled by J.Mayes at ECU 44. "
    assert _as_ruled(caught + note + "overturned. " + stands) == stands
    assert _as_ruled(caught + note + "upheld.") == caught + note + "upheld."
    assert _as_ruled(caught + note + "overturned.") == caught + note + "overturned."


@pytest.mark.parametrize(
    ("text", "code", "want"),
    [
        # a throw run in after the catch, 2017-20
        (
            "B.Wimbush complete to N.Weishar. N.Weishar runs 12 yards for a touchdown. J.Yoon extra point is GOOD.",
            "TD",
            "67",
        ),
        ("D.Pierce rushed to USF End Zone for 7 yards. D.Pierce for 7 yards, TOUCHDOWN.", "TD", "68"),
        # a made kick coded a bare "FG"
        ("R.Patterson 36 yards Field Goal is Good.", "FG", "59"),
        ("R.Patterson 36 yards Field Goal is No Good.", "FG", "60"),
        # the try after the score is not the play: a run stays a run, and its foul does not wipe out a pick-six
        (
            "T.McGowan runs 2 yards for a touchdown. D.Mack complete to O.Anderson. O.Anderson to LSU End Zone for "
            "2 yards. Conversion is good.",
            "TD",
            "68",
        ),
        (
            "J.Blackman incomplete. INTERCEPTED by W.Harts at FSU 26. W.Harts runs 26 yards for a touchdown. "
            "J.Daniels incomplete. Penalty on FSU J.McRae, Holding, 2 yards, enforced at FSU 3. No Play. J.Daniels to "
            "FSU End Zone for 1 yard. Conversion is good.",
            "TD",
            "36",
        ),
        (
            "R.Guay 35 yards Field Goal is Good. Penalty on VAN D.Odeyingbo, Holding, 10 yards, enforced at BAY 17. "
            "No Play.",
            "FG",
            "8",
        ),
        # a pick coded an incompletion, 2017-20, and a run coded a pass, 2021
        ("N.Tronti incomplete. INTERCEPTED by T.Pickens at MEM 1. T.Pickens to MEM 2 for 1 yard.", "INC", "26"),
        ("G.Muehlstein incomplete. Intended for J.Stewart.", "INC", "3"),
        ("J.Reed rushed to MSU 38 for 9 yards. Tackled by B.Bolden at MSU 38.", "PASS", "5"),
        ("C.Verdell pass complete. Catch made by J.Reed for 9 yards.", "PASS", "24"),
    ],
)
def test_fox_types_what_the_words_say(text, code, want):
    assert _classify({"playDescription": text}, [{"text": code}], "home", {}, 1)[0] == want
