"""Real plays whose sentence says more than the parser used to read, one block per wording.

Each row is a real play's text and the type its source gave it, written over plain runs of one stored game
(401772921, GB @ DAL, 2025 week 4), as in ``test_nfl_fumble_typed_text``.
"""

import gzip
import json
from functools import lru_cache
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl import NFLPlayProcess
from sportsdataverse.nfl.nfl_pbp import _NFL_REVERSED_RECEIVER_RE, _nfl_side_of_abbrev

GAME = Path(__file__).parent / "fixtures" / "summary_401772921_trimmed.json.gz"
RUSH, CATCH, SACK = ("5", "Rush"), ("24", "Pass Reception"), ("7", "Sack")
INCOMPLETE = ("3", "Pass Incompletion")
PENALTY, SAFETY, PUNT = ("8", "Penalty"), ("20", "Safety"), ("52", "Punt")
RUSH_TD, PASS_TD = ("68", "Rushing Touchdown"), ("67", "Passing Touchdown")
XP_GOOD, XP_MISSED = ("61", "Extra Point Good"), ("62", "Extra Point Missed")
LOST = ("29", "Fumble Recovery (Opponent)")

PLAYS = [
    # The league's 2001-03 text puts a space after the initial. 220112013 (OAK, January 2002)
    (
        "C. Garner up the middle to OAK 30 for 7 yards (S.Martin, M.Jones).",
        RUSH,
        {"rusher_player_name": "C.Garner"},
    ),
    (
        "R. Gannon pass to R. Williams pushed ob at OAK 37 for 7 yards (M.Coleman).",
        CATCH,
        {"passer_player_name": "R.Gannon", "receiver_player_name": "R.Williams"},
    ),
    # Extra points with a row of their own. 210909020, 2001
    (
        "Extra point by John Hall (NYJ) is good.",
        XP_GOOD,
        {"xp_attempt": True, "xp_made": True, "xp_kicker_player_name": "J.Hall"},
    ),
    (
        "Extra point by John Hall (NYJ) is no good.",
        XP_MISSED,
        {"xp_attempt": True, "xp_made": False, "xp_kicker_player_name": "J.Hall"},
    ),
    # Touchdown summaries with "Yard". 400791497 and 400791489, 2015; 400951775, 2017
    (
        "Chris Ivory 10 Yard Rush N.Folk extra point is GOOD, Center-T.Purdum, Holder-R.Quigley.",
        RUSH_TD,
        {"rusher_player_name": "C.Ivory", "xp_made": True},
    ),
    ("Eddie Lacy 2 Yard Rush M.Crosby extra point is GOOD ", RUSH_TD, {"rusher_player_name": "E.Lacy"}),
    (
        "Todd Gurley II 6 Yard Rush (Kick formation) G.Zuerlein extra point is GOOD, Center-J.McQuaide, "
        "Holder-J.Hekker.",
        RUSH_TD,
        {"rusher_player_name": "T.Gurley"},
    ),
    # Punts that were muffed, or went one yard. 281026015, 2008; 401547399, 2023
    (
        "(Punt formation) B.Fields punts 43 yards to BUF 23, Center-J.Denney. R.Parrish MUFFS catch, RECOVERED by "
        "MIA-J.Allen at BUF 22. J.Allen to BUF 22 for no gain (R.Parrish).",
        LOST,
        {"yds_punted": 43, "rush": False},
    ),
    (
        "R.Stonehouse punts 1 yard to TEN 28, Center-M.Cox, out of bounds.",
        PUNT,
        {"yds_punted": 1, "punter_player_name": "R.Stonehouse"},
    ),
    # 300103016, January 2010: full names, "rush over"
    (
        "Ahmad Bradshaw rush over left end for 4 yards to the NYGIANTS 35, tackled by Tyrell Johnson.",
        RUSH,
        {"rusher_player_name": "A.Bradshaw"},
    ),
    # "X Pass From Y": X caught it. 400791485, 2015; 320930020, 2012
    (
        "Scott Chandler Pass From Tom Brady for 1 Yard S.Gostkowski extra point is GOOD, Center-J.Cardona, "
        "Holder-R.Allen.",
        PASS_TD,
        {"passer_player_name": "T.Brady", "receiver_player_name": "S.Chandler"},
    ),
    (
        "Jeff Cumberland 5 Yard Pass From Mark Sanchez",
        PASS_TD,
        {"passer_player_name": "M.Sanchez", "receiver_player_name": "J.Cumberland"},
    ),
    # Full names in the league's own wording. 281207008, 2008; 311120025, 2011
    (
        "Kevin Smith right tackle to MIN 28 for 14 yards (M.Williams).",
        RUSH,
        {"rusher_player_name": "K.Smith"},
    ),
    ("Alex Smith kneels to ARZ 48 for no gain.", RUSH, {"rusher_player_name": "A.Smith"}),
    # 401220340, 2020, as Yahoo tells it
    ("K.Cousins sacked for no gain.", SACK, {"sack": True, "yds_sacked": 0}),
    # A foul after the play is added to it. 2023 and 2024 (CBS types them penalties)
    (
        "R.Wilson left end to DEN 32 for 7 yards (J.Ward). PENALTY on HOU-J.Ward, Unnecessary Roughness, 15 yards, "
        "enforced at DEN 32.",
        PENALTY,
        {"rush": True, "rusher_player_name": "R.Wilson", "yds_rushed": 7, "penalty_flag": True},
    ),
    (
        "K.Walker right end to WSH 8 for 4 yards (B.St-Juste). PENALTY on WSH-B.St-Juste, Face Mask, 4 yards, "
        "enforced at WSH 8.",
        PENALTY,
        {"rush": True, "rusher_player_name": "K.Walker", "yds_rushed": 4, "penalty_flag": True},
    ),
    # 2021: intentional grounding is an attempt
    (
        "K.Cousins pass incomplete short right [D.Armstrong]. PENALTY on MIN-K.Cousins, Intentional Grounding, 13 "
        "yards, enforced at MIN 48.",
        PENALTY,
        {"pass": True, "completion": False, "passer_player_name": "K.Cousins", "penalty_flag": True},
    ),
    # 2011: grounding in the end zone
    (
        "J.Skelton pass incomplete short right [C.Ah You].PENALTY on ARI-J.Skelton, Intentional Grounding, 9 yards, "
        "enforced in End Zone, SAFETY.",
        SAFETY,
        {"pass": True, "rush": False, "passer_player_name": "J.Skelton", "completion": False},
    ),
    # 401220162, 2020: caught, fumbled, thrown back and lost in the end zone; the box counts the catch
    (
        "(Shotgun) B.Mayfield pass short middle to K.Hunt to CLE 27 for 2 yards. FUMBLES, recovered by CLE-R.Higgins "
        "at CLE 27. R.Higgins to CLE 21 for -6 yards. Lateral to B.Mayfield to CLE 15 for -6 yards. FUMBLES, "
        "recovered by CLE-J.Landry at CLE 0. J.Landry pushed ob in End Zone, SAFETY (M.Humphrey).",
        SAFETY,
        {"pass": True, "completion": True, "passer_player_name": "B.Mayfield", "receiver_player_name": "K.Hunt"},
    ),
    # A sack on the try is not a sack on the touchdown. 401030754, 2018, from NFL.com and from ESPN
    (
        "(No Huddle, Shotgun) M.Ryan pass short right to A.Hooper for 3 yards, TOUCHDOWN. TWO-POINT CONVERSION "
        "ATTEMPT. M.Ryan is sacked. ATTEMPT FAILS.",
        PASS_TD,
        {"passer_player_name": "M.Ryan", "receiver_player_name": "A.Hooper", "sack": False},
    ),
    (
        "Austin Hooper Pass From Matt Ryan for 3 Yrds TWO-POINT CONVERSION ATTEMPT. M.Ryan is sacked. ATTEMPT FAILS.",
        PASS_TD,
        {"passer_player_name": "M.Ryan", "receiver_player_name": "A.Hooper", "sack": False},
    ),
    # A play the penalty wiped out is still nobody's
    (
        "A.Jones left end to GB 40 for 6 yards (D.Lawrence). PENALTY on GB-J.Myers, Offensive Holding, 10 yards, "
        "enforced at GB 34 - No Play.",
        PENALTY,
        {"rush": False, "pass": False},
    ),
    (
        "PENALTY on DAL-T.Smith, False Start, 5 yards, enforced at DAL 30 - No Play.",
        PENALTY,
        {"rush": False, "pass": False},
    ),
    # A middle initial is not the start of a short name, so the name stays as ESPN spells it. 260917025, 2006
    (
        "Alex D. Smith pass complete to Antonio Bryant for a 72 yard Touchdown.",
        PASS_TD,
        {"passer_player_name": "Alex D. Smith", "receiver_player_name": "Antonio Bryant"},
    ),
    # "Floyd" and "Boyd" end like a yard. 400791609, 2015
    (
        "Michael Floyd Pass From Carson Palmer for 60 Yrds C.Catanzaro extra point is GOOD.",
        PASS_TD,
        {"passer_player_name": "C.Palmer", "receiver_player_name": "M.Floyd"},
    ),
    # A strip sack's yards are the sack's, not the recovery's (Yahoo). 401671634, 2024
    (
        "M.Rudolph sacked for -5 yards (T.Walker). FUMBLES, recovered by TEN-J.Latham. J.Latham for no gain.",
        SACK,
        {"sack": True, "yds_sacked": -5},
    ),
    # ESPN's 2005 extra points carry a type and no text. 250908017
    (None, XP_GOOD, {"xp_attempt": True, "xp_made": True}),
    # The receiver of the ruling that stands, not of the one reversed. 401873052, 2026
    (
        "(Shotgun) J.Daniels pass short left to T.Burks to NYG 14 for 14 yards (D.Smoot).New York Giants challenged the "
        "pass completion ruling, and the play was REVERSED.(Shotgun) J.Daniels pass incomplete short left to S.Diggs "
        "(D.Banks).",
        INCOMPLETE,
        {"passer_player_name": "J.Daniels", "receiver_player_name": "S.Diggs", "completion": False},
    ),
    # A sack that states no yards: "no gain" is the recovery's. 331208023, 2013
    (
        "Ben Roethlisberger sacked by Cameron Wake and Cody Wallace, fumbled, forced by Cameron Wake, recovered by MIAMI "
        "Randy Starks at the PITTSBURGH 31, Randy Starks for no gain, to the PITTSBURGH 31.",
        SACK,
        {"sack": True, "yds_sacked": None},
    ),
    # ... while a fumble before the sack leaves the sack's yards alone. 230928007, 2003
    (
        "J.Plummer FUMBLES (Aborted) at DEN 30, and recovers at DEN 26. J.Plummer sacked at DEN 21 for -9 yards "
        "(E.Holmes).",
        SACK,
        {"sack": True, "yds_sacked": -9},
    ),
    # The punt of the ruling that stands. 401030915, 2018
    (
        "R.Dixon punts 47 yards to end zone, Center-Z.DeOssie, Touchback. New York Giants challenged the touchback "
        "ruling, and the play was REVERSED. R.Dixon punts 38 yards to TEN 9, Center-Z.DeOssie, downed by NYG-U.Eligwe.",
        ("52", "Punt"),
        {"yds_punted": 38},
    ),
    # Fox's run with neither lane nor spot, fumbled. 401671618, 2024
    (
        "J.Brissett for -3 yards. J.Brissett FUMBLES, recovered by NE-J.Brissett at NYJ 5.",
        ("9", "Fumble Recovery (Own)"),
        {"rush": True, "rusher_player_name": "J.Brissett"},
    ),
    # ... but a fumble picked up and thrown is a pass. 401671850, 2024
    (
        "K.Murray for -9 yards. K.Murray FUMBLES (C.Campbell), recovered by ARI-K.Murray at ARI 17. K.Murray pass "
        "incomplete short left.",
        ("9", "Fumble Recovery (Own)"),
        {"rush": False, "pass": True},
    ),
    # ESPN's full-name wording, told by 23 games of 2009-16 (the Pro Bowls and two Super Bowls among them). The names
    # come out as the league writes them, and "text" stays ESPN's. 331209003, 2013
    (
        "Kyle Orton pass complete to Miles Austin for 15 yards to the CHICAGO 31 for a 1ST down.",
        ("24", "Pass Completion"),
        {
            "type.text": "Pass Completion",
            "passer_player_name": "K.Orton",
            "receiver_player_name": "M.Austin",
        },
    ),
    (
        "Eli Manning pass incomplete to Victor Cruz, broken up by Patrick Peterson.",
        INCOMPLETE,
        {"receiver_player_name": "V.Cruz", "pass_breakup_player_name": "P.Peterson", "completion": False},
    ),
    (
        "Joe Flacco sacked by Ahmad Brooks for a loss of 8 yards to the BALTIMORE 9.",
        SACK,
        {"sack_player_name": "A.Brooks", "passer_player_name": "J.Flacco"},
    ),
    (
        "Thomas Morstead punt for 50 yards, punt out-of-bounds at the DETROIT 36.",
        PUNT,
        {"punter_player_name": "T.Morstead", "yds_punted": 50, "punt_oob": True},
    ),
    (
        "Andy Dalton pass intercepted Richard Sherman return for 6 yds to the NFC 42",
        ("26", "Interception Return"),
        {"interception_player_name": "R.Sherman", "int": True},
    ),
    # Typed an interception, told as an incompletion. 331208023, 2013
    (
        "Ryan Tannehill pass incomplete to Mike Wallace.",
        ("26", "Interception Return"),
        {"type.text": "Pass Incompletion", "int": False, "receiver_player_name": "M.Wallace"},
    ),
    # A first name cut to two or three letters, then a space
    (
        "A.Luck pass short right to Jo. Brown to IND 40 for 6 yards (Jz. Rodgers).",
        CATCH,
        {"receiver_player_name": "Jo.Brown"},
    ),
    # A play ESPN types "Penalty" and whose text never gets to "No Play" is one: cut off at 256 characters, or
    # without the foul. 331229004 and 320909005
    (
        "(Shotgun) A.Dalton pass incomplete deep left to M.Jones (J.Ihedigbo). BLT-J.Ihedigbo was injured during the "
        "play.  Penalty on BLT-J.Ihedigbo, Illegal Contact, declined. PENALTY on BLT-J.Ihedigbo, Unnecessary "
        "Roughness, 12 yards, enforced at BLT 24 - No Pla",
        PENALTY,
        {"type.text": "Penalty", "penalty_no_play": True, "pass_attempt": False},
    ),
    (
        "(Shotgun) M.Vick pass short right to C.Harbor to PHI 35 for 5 yards (C.Robertson). ",
        PENALTY,
        {"type.text": "Penalty", "penalty_no_play": True, "completion": False},
    ),
    # Two share a sack in ESPN's long wording. ESPN 400878708, 2017
    (
        "Kirk Cousins sacked by Von Miller and Geno Atkins for a loss of 8 yards to the AFC 28",
        SACK,
        {"sack_player_name": "V.Miller", "sack_player_name2": "G.Atkins", "yds_sacked": -8},
    ),
    # A completion replay turned into an interception is the interception
    (
        "Kyle Orton pass complete to Miles Austin for 15 yards. The play was REVERSED. Kyle Orton pass intercepted by "
        "Von Miller at the DALLAS 32, returned for no gain",
        ("52", "Pass Interception"),
        {"completion": False, "int": True, "interception_player_name": "V.Miller"},
    ),
    # A kick a flag wiped out is kicked again. Fox 401772883, 2025
    (
        "Y.Koo extra point is good. PENALTY on NYG-A.Schlottmann, Chop Block, 15 yards, accepted. No Play.",
        PENALTY,
        {"xp_attempt": False, "xp_made": False},
    ),
    # A pass to no one names no one. ESPN 400874717, 2016
    (
        "(Shotgun) D.Brees to NO 23 for -4 yards. FUMBLES, and recovers at NO 11. D.Brees pass incomplete left. PENALTY "
        "on NO-D.Brees, Intentional Grounding, 20 yards, enforced at NO 27.",
        INCOMPLETE,
        {"receiver_player_name": None},
    ),
    # A passer past the line is a runner, whatever he throws. CBS 401128063, 2019
    (
        "G.Minshew II scrambles up the middle to JAX 24 for 4 yards. G.Minshew II pass incomplete short right to "
        "L.Fournette. PENALTY on JAX-G.Minshew II, Illegal Forward Pass, 5 yards, enforced at JAX 24.",
        INCOMPLETE,
        {"type.text": "Rush", "rusher_player_name": "G.Minshew II", "pass_attempt": False},
    ),
]


@lru_cache(maxsize=1)
def _frame() -> pl.DataFrame:
    summary = json.loads(gzip.decompress(GAME.read_bytes()))
    rows = [
        p
        for d in summary["drives"]["previous"]
        for p in d["plays"][1:-1]
        if p.get("type", {}).get("text") == "Rush" and not p.get("scoringPlay")
    ]
    rows = rows[::2] + rows[1::2]
    assert len(rows) >= len(PLAYS)
    for row, (text, (type_id, kind), _) in zip(rows, PLAYS):
        row["text"], row["type"] = text, {**row["type"], "id": type_id, "text": kind}
        if kind == "Sack":
            row["statYardage"] = 0  # as ESPN has it on a sack that ended in a fumble
    proc = NFLPlayProcess(gameId=401772921)
    proc.espn_nfl_pbp(summary=summary)
    proc.run_processing_pipeline()
    return pl.DataFrame(proc.plays_json, infer_schema_length=None)


@pytest.mark.parametrize(("text", "kind", "want"), PLAYS, ids=[(p[0] or "no text")[:42] for p in PLAYS])
def test_the_play_is_read_from_its_words(text, kind, want):
    row = _frame().filter(pl.col("text").eq_missing(text), pl.col("type.text") == kind[1] if text is None else True)
    assert row.height == 1
    assert row.select(list(want)).to_dicts()[0] == want


def test_a_reversal_cut_off_inside_the_name_is_not_read():
    """321209023 (2012): the text stops at 256 characters, so the first telling keeps the whole name."""
    told = "and the play was REVERSED. (No Huddle, Shotgun) B.Roethlisberger pass incomplete deep middle to J.Cotche"
    read = pl.Series([told, told + "ry (M.Gilchrist)."]).str.extract(_NFL_REVERSED_RECEIVER_RE, 1)
    assert read.to_list() == [None, "J.Cotchery"]


@pytest.mark.parametrize(
    ("code", "home", "away", "side"),
    [
        ("SD", "LAC", "GB", "home"),
        ("OAK", "KC", "LV", "away"),
        ("SL", "LAR", "SD", "home"),
        ("SD", "LAR", "LAC", "away"),
        ("ST", "NYG", "STL", "away"),
    ],
)
def test_a_moved_clubs_old_code_is_that_club(code, home, away, side):
    assert _nfl_side_of_abbrev(code, home, away) == side


def _moved_club_play(text: str, type_id: str, kind: str) -> dict:
    """One run by a club filed as LAC whose text says SD; ``{spot}`` is where the snap was, on its own side."""
    summary = json.loads(gzip.decompress(GAME.read_bytes()))
    row = next(
        p
        for d in summary["drives"]["previous"]
        for p in d["plays"][1:-1]
        if p["type"]["text"] == "Rush" and not p.get("scoringPlay") and 60 < p["start"]["yardsToEndzone"] < 90
    )
    offense, spot = str(row["start"]["team"]["id"]), 100 - row["start"]["yardsToEndzone"]
    for team in summary["header"]["competitions"][0]["competitors"]:
        if str(team["team"]["id"]) == offense:
            team["team"]["abbreviation"] = "LAC"
    row["type"], row["statYardage"] = {**row["type"], "id": type_id, "text": kind}, 0
    row["text"] = text.format(spot=spot, foul=spot + 2, end=spot + 6)
    proc = NFLPlayProcess(gameId=401772921)
    proc.espn_nfl_pbp(summary=summary)
    proc.run_processing_pipeline()
    return next(p for p in proc.plays_json if p["text"] == row["text"])


def test_a_moved_clubs_spot_is_on_its_own_half():
    """231214024 (2003): NFL.com files the Chargers as LAC and writes "SD 35", which read as the Packers' 35."""
    play = _moved_club_play(
        "L. Tomlinson up the middle to SD {spot} for no gain. FUMBLES, and recovers at SD {spot}. "
        "L. Tomlinson to SD {spot} for no gain (K.Gbaja-Biamila, N.Diggs).",
        "9",
        "Fumble Recovery (Own)",
    )
    assert (play["rush"], play["yds_rushed"]) == (True, 0)


def test_a_moved_clubs_foul_is_marked_off_on_its_own_half():
    play = _moved_club_play(
        "L.Tomlinson left end to SD {end} for 6 yards (N.Diggs).PENALTY on SD-B.Leber, Offensive Holding, 10 yards, "
        "enforced at SD {foul}.",
        "5",
        "Rush",
    )
    assert play["yds_rushed"] == 2


def test_a_moved_club_is_credited_with_its_recovery():
    """231102008 (2003): "RECOVERED by OAK-N.Asomugha" gave no club, so Detroit's lost fumble was no turnover."""
    play = _moved_club_play(
        "L.Tomlinson left end to SD {end} for 6 yards (N.Diggs). FUMBLES (N.Diggs), recovered by SD-B.Leber at SD {end}.",
        "9",
        "Fumble Recovery (Own)",
    )
    assert play["recovery_team"] is not None
    assert play["recovery_team"] == play["start.pos_team.id"]


def test_a_forced_fumble_in_the_long_wording_stays_forced():
    summary = json.loads(gzip.decompress(GAME.read_bytes()))
    plays = [p for d in summary["drives"]["previous"] for p in d["plays"][1:-1]]
    row = next(p for p in plays if p["type"]["text"] == "Rush" and not p.get("scoringPlay"))
    row["text"] = (
        "LeSean McCoy rush over right tackle for 5 yards, fumbled, forced by Champ Bailey, recovered by AFC Champ "
        "Bailey at the AFC 15, tackled by Tony Gonzalez."
    )
    proc = NFLPlayProcess(gameId=401772921)
    proc.espn_nfl_pbp(summary=summary)
    proc.run_processing_pipeline()
    play = next(p for p in proc.plays_json if str(p["id"]) == str(row["id"]))
    assert (play["forced_fumble"], play["havoc"]) == (True, True)
    assert play["text"] == row["text"]


def test_a_forcer_only_the_player_list_names_counts():
    """A scoring summary's text names no forcer; ESPN's player list is joined after the flags are first set."""
    summary = json.loads(gzip.decompress(GAME.read_bytes()))
    plays = [p for d in summary["drives"]["previous"] for p in d["plays"][1:-1]]
    row = next(p for p in plays if p["type"]["text"] == "Rush" and not p.get("scoringPlay"))
    row["text"] = "Budda Baker 36 Yd Fumble Return (Phil Dawson Kick)"
    listed = {"game_id": 401772921, "play_id": int(row["id"])}
    listed |= {"forced_by_player_name": "Chandler Jones", "forced_by_player_id": "2577417"}
    proc = NFLPlayProcess(gameId=401772921, participants=pl.DataFrame([listed]))
    proc.espn_nfl_pbp(summary=summary)
    proc.run_processing_pipeline()
    play = next(p for p in proc.plays_json if str(p["id"]) == str(row["id"]))
    assert play["fumble_forced_player_name"] == "Chandler Jones"
    assert (play["forced_fumble"], play["havoc"]) == (True, True)


def test_a_completion_espn_gives_no_yards_or_spot_is_no_touchdown():
    """ESPN files 3209200290119 as an interception, 0 yards from a spot 0 yards out, on a 12-yard completion."""
    summary = json.loads(gzip.decompress(GAME.read_bytes()))
    plays = [p for d in summary["drives"]["previous"] for p in d["plays"][1:-1]]
    row = next(p for p in plays if p["type"]["text"] == "Rush" and not p.get("scoringPlay"))
    row["text"] = (
        "Newton, Cam pass short right complete to Tolbert, Mike for 12 yards to the CAROLINA32 (Webster, Corey)."
    )
    row["type"] = {**row["type"], "id": "6", "text": "Pass Interception"}
    row["statYardage"] = 0
    row["start"] = {**row["start"], "yardsToEndzone": 0, "yardLine": 0}
    proc = NFLPlayProcess(gameId=401772921)
    proc.espn_nfl_pbp(summary=summary)
    proc.run_processing_pipeline()
    play = next(p for p in proc.plays_json if str(p["id"]) == str(row["id"]))
    assert (play["pass_depth"], play["pass_direction"], play["pass_length"]) == ("short", "right", "short")
    assert (play["type.text"], play["pass_td"], play["int"], play["completion"]) == (
        "Pass Completion",
        False,
        False,
        True,
    )
