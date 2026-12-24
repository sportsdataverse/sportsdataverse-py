"""Play-text forms the CFB parser misread or left unread, one real play from every era each form occurs in.

Found by grading every ESPN play of 2004-26 against its own words (``tools/play_text_audit``). ESPN's wording
changes at 2005, 2007, 2014, 2025 and 2026, so a form that spans a change has a play on both sides of it.
Fixtures: ``cfbfastR-cfb-raw/cfb/json/raw/{game_id}.json`` trimmed to the keys the processor reads
(``fixtures/play_text_forms``), and games other tests already store.
"""

import gzip
import json
from functools import lru_cache
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb import cfb_pbp
from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

pytestmark = [
    pytest.mark.filterwarnings(
        r"ignore:CFB game \d+. no pregame (spread|total) is available:sportsdataverse.errors.DefaultOddsWarning"
    ),
    # 252460127 and 401862843 file one play a period early; test_cfb_whole_game_oracle.py asserts the warning
    pytest.mark.filterwarnings(r"ignore:CFB game \d+. the period steps back:sportsdataverse.errors.PlayOrderWarning"),
]
FIX = Path(__file__).parent / "fixtures"


@lru_cache(maxsize=None)
def _plays(game_id: int) -> pl.DataFrame:
    path = next(FIX.rglob(f"summary_{game_id}*.json*"))
    raw = path.read_bytes()
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=json.loads(gzip.decompress(raw) if path.suffix == ".gz" else raw))
    proc.run_processing_pipeline()
    return proc.plays_frame


def _check(game_id: int, needle: str, want: dict) -> None:
    rows = _plays(game_id).filter(pl.col("text").str.contains(needle, literal=True))
    assert rows.height == 1, (needle, rows["text"].to_list())
    got = rows.select(list(want)).to_dicts()[0]
    assert got == want


NAMES = [
    # the word "to", not the letters: Cupito, Dapolito, Blythe, Arceto, Priore ...
    (242620066, "Bret Meyer (ISU) pass right side complete to Todd Blythe (ISU) for a 39", "receiver", "Todd Blythe"),
    (303030344, "Chris Relf pass complete to Arceto Clark for 21 yards for a TOUCHDOWN", "receiver", "Arceto Clark"),
    # the word "for", not the letters
    (293180265, "Reid Forrest punt for 54 yards", "punter", "Reid Forrest"),
    # "rush, fumbled" and "scramble for" name a runner as much as "rush for" does
    (282430151, "Patrick Pinkney rush, fumbled", "rusher", "Patrick Pinkney"),
    (293180201, "Christine Michael rush, fumbled", "rusher", "Christine Michael"),
    (322942309, "Brian Fields rush, fumbled", "rusher", "Brian Fields"),
    (303580202, "Bryant Moniz scramble for 14 yards", "rusher", "Bryant Moniz"),
    (313160024, "Andrew Luck scramble for 8 yards", "rusher", "Andrew Luck"),
    # a scoring summary has no "to"
    (400547746, "Stanton Seckinger 19 Yd pass from Cole Stoudt", "receiver", "Stanton Seckinger"),
    (401525852, "Drake Stoops 2 Yd pass from Dillon Gabriel", "receiver", "Drake Stoops"),
    # a III keeps its surname
    (401112254, "Jack Coan pass complete to Danny Davis III for 8 yds", "receiver", "Danny Davis III"),
    (401309899, "Will Plummer pass complete to Stanley Berryhill III for 18 yds", "receiver", "Stanley Berryhill III"),
]


@pytest.mark.parametrize("game_id, needle, role, name", NAMES)
def test_names(game_id, needle, role, name):
    _check(game_id, needle, {f"{role}_player_name": name})


YARDS = [
    # the gain is the runner's, not the "return for no gain" after the fumble
    (252460127, "William Mcelroy rush for 6 yards, fumbled", {"yds_rushed": 6}),
    (
        400547866,
        "Michael Cummings run for a loss of 2 yards to the Kans 33 Michael Cummings fumbled",
        {"yds_rushed": -2},
    ),
    (401309611, "Chandler Rogers run for a loss of 3 yards to the LaMon 22 fumbled", {"yds_rushed": -3}),
    (263150084, "Chad Henne pass complete to Carson Butler for 1 yard for no gain, fumbled", {"yds_receiving": 1}),
    (303030344, "Mike Hartline pass intercepted by Chris White at the MisSt 23, returned for 5", {"yds_int_return": 5}),
    # a tipped punt keeps the yards its text states
    (400763564, "TEAM punt 11 yards to the Illin 49, blocked", {"punt_blocked": True, "yds_punted": 11}),
    (
        401112254,
        "TEAM punt for 13 yds, punt out-of-bounds at the OhSt 30. Blocked",
        {"punt_blocked": True, "yds_punted": 13},
    ),
    (401777352, "#28 E.Crenshaw punt 30 yards to the TROY44 blocked", {"punt_blocked": True, "yds_punted": 30}),
    # a run ESPN typed "Penalty" is credited to the spot of the foul: the smaller figure
    (
        401869969,
        "#7 L.Winfield rush right for 20 yards gain (2)",
        {"type.text": "Penalty", "rush": True, "yds_rushed": 2},
    ),
    # the same with no parentheses: a carry, still out of the team's scrimmage plays (#1556)
    (
        401762512,
        "(08:53) #3 C.Hellums rush left for 4 yards gain to the Tulsa37",
        {"type.text": "Penalty", "rush": True, "yds_rushed": 4, "scrimmage_play": False},
    ),
]


@pytest.mark.parametrize("game_id, needle, want", YARDS)
def test_yards(game_id, needle, want):
    _check(game_id, needle, want)


KICKS = [
    # a kick that ends in a safety happened
    (263010084, "Tyson Beattie punt for 45 yards", {"punt": True, "yds_punted": 45, "safety": True}),
    (293180265, "Team punt blocked by Sean Westgate", {"punt": True, "punt_blocked": True, "safety": True}),
    (400603831, "TEAM punt blocked by D. Walker for a SAFETY", {"punt": True, "punt_blocked": True, "safety": True}),
    (401525852, "Iowa State punt blocked, recovered in end zone", {"punt": True, "punt_blocked": True, "safety": True}),
    # a blocked extra point is an attempt, on its own row or on the touchdown's
    (242620066, "Extra point by Chris Nendick (NIU) is blocked", {"xp_attempt": True, "xp_made": False}),
    (
        272870068,
        "for a TOUCHDOWN.   Brett Jaekle extra point BLOCKED",
        {"xp_attempt": False, "touchdown": True},  # ESPN files the kick again on the next row
    ),
    (302450154, "Devon Brown rush for 85 yards for a TOUCHDOWN", {"xp_attempt": True, "xp_made": True, "rush": True}),
]


@pytest.mark.parametrize("game_id, needle, want", KICKS)
def test_kicks(game_id, needle, want):
    _check(game_id, needle, want)


VENDOR = [
    # 2025+: typed by the fumble or the flag that followed it
    (401756940, "#99 L.Marjan kickoff 56 yards", {"type.text": "Kickoff", "kickoff_play": True, "yds_kickoff": 56}),
    (401756930, "#99 S.Rusnak kickoff 64 yards", {"type.text": "Kickoff Team Fumble Recovery", "kickoff_play": True}),
    (401856864, "#98 I.French kickoff 62 yards", {"type.text": "Kickoff", "kickoff_play": True, "yds_kickoff": 62}),
    (401754598, "#98 C.Noonkester punt 42 yards", {"type.text": "Punt Team Fumble Recovery", "yds_punted": 42}),
    (401864533, "#95 E.Baulch punt 39 yards", {"type.text": "Punt", "yds_punted": 39, "yds_punt_return": -1}),
    (401862843, "#46 O.Straw punt 55 yards to the UNT00, Touchback PENALTY", {"type.text": "Punt", "punt_tb": True}),
    (401856751, "sacked for loss of 2 yards to the UK35", {"type.text": "Sack", "sack": True, "yds_sacked": -2}),
    (
        401757309,
        "#9 S.Locklear pass complete short left to #89 J.Schuchts caught at UTEP32",
        {"type.text": "Pass Reception"},
    ),
    (401858221, "Ineligible Downfield on Pass declined", {"type.text": "Pass Incompletion", "pass_attempt": True}),
    # an enforced foul leaves the attempt, but the type stays "Penalty" and out of the team's scrimmage plays
    (
        401866447,
        "(12:43) Shotgun #6 K.Luster pass incomplete short right to #1",
        {"type.text": "Penalty", "pass_attempt": True, "scrimmage_play": False},
    ),
    (401628424, "Conner Weigman pass intercepted by Tayden Barnes", {"type.text": "Interception Return", "int": True}),
]


@pytest.mark.parametrize("game_id, needle, want", VENDOR)
def test_vendor_snaps_typed_by_what_followed(game_id, needle, want):
    _check(game_id, needle, want)


RETURNS = [
    # ESPN's short scoring line names the returner only: he is not the kicker or the punter
    (400953391, "Juwan Washington 78 Yd Kickoff Return", "kickoff_return", "Juwan Washington", 78),
    (401761667, "Jaylen Jenkins 100 Yd Kickoff Return", "kickoff_return", "Jaylen Jenkins", 100),
    (401420836, "Jayden Price 66 Yd Punt Return", "punt_return", "Jayden Price", 66),
    (401752749, "Ryan Niblett 79 Yd Punt Return", "punt_return", "Ryan Niblett", 79),
    # 2004 tags a player with his team
    (242620066, "returned 36 yards by Dan Sheldon (NIU)", "punt_return", "Dan Sheldon", 36),
    (242620066, "returned by Dan Sheldon (NIU) to the Huskies 17 for no gain", "punt_return", "Dan Sheldon", 0),
]


@pytest.mark.parametrize("game_id, needle, kind, name, yards", RETURNS)
def test_the_returner_and_his_yards(game_id, needle, kind, name, yards):
    kicker = {"kickoff_return": "kickoff_player_name", "punt_return": "punter_player_name"}[kind]
    want = {f"{kind}_player_name": name, f"yds_{kind}": yards}
    if game_id != 242620066:
        want[kicker] = None
    _check(game_id, needle, want)


@pytest.mark.parametrize(
    "game_id, needle, want",
    [
        (401420836, "Will Mostaert 5 Yd Fumble Return", {"fumble_recovered_player_name": "Will Mostaert"}),
        (401420836, "Destin Talbert 56 Yd Return of Blocked Field Goal", {"fg_return_player_name": "Destin Talbert"}),
        (400953391, "Elijah Riley 29 Yd Fumble Return", {"yds_fumble_return": 29}),
        (401762818, "Brendan Tighe 30 Yd Return of Blocked Punt", {"yds_punt_return": 30, "punter_player_name": None}),
    ],
)
def test_other_short_return_scores(game_id, needle, want):
    rows = _plays(game_id).filter(pl.col("text").str.contains(needle, literal=True))
    assert rows.height >= 1
    assert rows.select(list(want)).unique().to_dicts() == [want]


FUMBLES = [
    # the sacker ends at the fumble; the man who recovered it is not the sacker
    ("Kyle Wright sacked by Adamm Oliver, fumbled at the Miami 35, recovered by Kamichael Hall, returned by Kamichael "
     "Hall for 8 yards at the Miami 27", "Adamm Oliver", "Kamichael Hall"),
    ("Kellen Clemens sacked by Mike Murphy, fumbled at the Mont 45, recovered by Max Unger at the Mont 45, tackled by "
     "Mike Murphy.", "Mike Murphy", "Max Unger"),
    # 2008-24 prints the team before the man
    ("Brock Osweiler sacked by Whitney Mercilus, fumbled, recovered by Illin Ian Thomas at the ArzSt 42, Ian Thomas for "
     "1 yard, to the ArzSt 41.", "Whitney Mercilus", "Ian Thomas"),
    ("Steven Montez sacked by Bradlee Anae for a loss of 8 yards to the Utah 33 Steven Montez fumbled, recovered by Utah "
     "Cody Barton , return for 0 yards , return for 13 yds to the Utah 33", "Bradlee Anae", "Cody Barton"),
    ("Jack Coan sacked by A.J. Epenesa to the Wisc 16 Jack Coan fumbled, recovered by Wisc Jack Coan , return for 0 yards",
     "A.J. Epenesa", "Jack Coan"),
    # the first recoverer, though the ball came loose again
    ("Anthony Brown sacked by Darian Roseboro for a loss of 6 yards to the BC 23 John Fadule fumbled, recovered by NCSt "
     "Eurndraus Bryant  , return for 14 yds to the NCSt 9 Eurndraus Bryant fumbled, recovered by BC Thadd Smith",
     "Darian Roseboro", "Eurndraus Bryant"),
]  # fmt: skip


@pytest.mark.parametrize("text, sacker, recoverer", FUMBLES)
def test_a_sack_fumble_names_both_men(text, sacker, recoverer):
    game = pl.DataFrame(
        {"text": [text, "A run for 2 yds to the Illin 44"], "sack": True, "fumble_vec": True, "pass": True}
    )
    got = game.select(sacker=cfb_pbp._sack_names(), team_then_man=cfb_pbp._recoverer_after_team()).row(0, named=True)
    assert got["sacker"].strip() == sacker
    assert got["team_then_man"] in (recoverer, None)
    # a first word the game's spots never use is the man's own first name
    assert (got["team_then_man"] is None) == ("recovered by " + recoverer in text)


@pytest.mark.parametrize(
    "text, name",
    [
        # printed twice, the second time surname first
        ("Cameron Ward fumbled, recovered by WSU Sam Lockett III No Huddle to the WSU 24 Ward,C fumbled, recovered by WSU "
         "Lockett III,Sam at the WSU 24", "Sam Lockett III"),
        # the next play's passer follows with nothing between
        ("DJ Uiagalelei run to the ORST 30 fumbled, recovered by ORST Calvin Hart Jr. Sanders, Shedeur rush for 3 yards",
         "Calvin Hart Jr."),
        ("Spencer Rattler pass to the SC 30 fumbled, recovered by SC DQ Smith Shotgun Leary,Devin pass to the SC 25",
         "DQ Smith"),
        ("Brendon Lewis run to the NEV 30 fumbled, recovered by NEV Brendon Lewis Lewis,Brendon rush middle for a loss",
         "Brendon Lewis"),
        ("Cole Snyder run to the EMU 30 fumbled, recovered by EMU Cole Snyder  Snyder,Cole rush middle for loss of 2",
         "Cole Snyder"),
        ("John Busha run to the AFA 30 fumbled, recovered by AFA John Busha QB Keeper BUSHA, John rush to the right",
         "John Busha"),
        ("Corey Coleman run to the Bayl 30 fumbled, recovered by Bayl Corey Coleman, Corey Coleman rush for a loss of 2",
         "Corey Coleman"),
        ("Rocco Becht run to the IowSt 30 fumbled, recovered by IowSt Ben Brahmer", "Ben Brahmer"),
    ],
)  # fmt: skip
def test_a_recoverer_is_read_at_the_first_recovery(text, name):
    assert pl.DataFrame({"text": [text]}).select(cfb_pbp._recoverer_after_team()).item() == name


@pytest.mark.parametrize(
    "text, team_only",
    [
        ("fumbled, recovered by IowSt IOWA ST Penalty, Unnecessary Roughness", True),
        ("fumbled, recovered by IowSt Ben Brahmer IOWA ST Penalty, Unnecessary Roughness", False),
        ("fumbled, recovered by IowSt Ben Brahmer", False),
    ],
)
def test_a_flagged_team_recovers_no_players_name(text, team_only):
    assert pl.Series([text]).str.contains(cfb_pbp._RECOVERED_BY_TEAM_ONLY_RE).item() is team_only


@pytest.mark.parametrize(
    "text, name",
    [
        ("Cesar Ramon kickoff for 56 yards returned by Roderick Rook-Chungong for 22 yards to the GTech 31",
         "Roderick Rook-Chungong"),
        ("Jonathan Wright punt 39 yards to the GSU43, fair catch by Jayson Foster, PENALTY GSU personal foul",
         "Jayson Foster"),
        ("Donnie Carona kickoff for 61 yards returned by Courtney Robinson, tackled by Jared Flannel for 8 yards",
         "Courtney Robinson"),
        ("Peter Mortell punt for 43 yards, returned by Macgarrett Kings Jr. for 29 yards to the MchSt 46.",
         "Macgarrett Kings Jr."),
        ("Punt by Tom Malone (USC) no return by Hokies.", None),
        ("Trenton Gill punt for 41 yds , returned by Sean Brown for a TD, (Christopher Dunn KICK)", "Sean Brown"),
    ],
)  # fmt: skip
def test_a_returner_is_never_cut_or_run_on(text, name):
    assert pl.DataFrame({"text": [text]}).select(pl.col("text").str.extract(cfb_pbp._RETURNED_BY_RE, 1)).item() == name


def test_a_2004_team_is_nobodys_kick_or_return():
    """ "Cyclones kickoff, touchback by Huskies." names two teams and no player."""
    rows = _plays(242620066).filter(pl.col("text").str.contains(r"^\w+ kickoff, |no return by "))
    assert rows.height >= 4
    named = ["kickoff_player_name", "kickoff_return_player_name", "punt_return_player_name"]
    assert rows.select(pl.col(named).is_not_null().sum()).row(0) == (0, 0, 0)
    punt = rows.filter(pl.col("text").str.starts_with("Punt by Anthony Gallagher"))
    assert punt["punter_player_name"].unique().to_list() == ["Anthony Gallagher"]


@pytest.mark.parametrize("game_id, tries", [(282780167, 3), (302452440, 8)])
def test_a_kick_with_its_own_row_counts_once(game_id, tries):
    # New Mexico's kick is filed before the pick-six it follows, Eastern Washington's after the next kickoff. The box
    # has 3 and 10. The second stays two short: the text of two of Nevada's seven touchdowns names no kick
    assert _plays(game_id)["xp_attempt"].sum() == tries


def test_a_foul_on_the_kicker_leaves_him_the_ball():
    # roughing the kicker, first down: the box counts the punt, and the kicking team runs the next play
    row = _plays(401868188).filter(pl.col("text").str.contains("C.Heimbach punt 42 yards to the GWU10", literal=True))
    assert row.select("type.text", "punt", "yds_punted").row(0) == ("Penalty", True, 42)
    assert row["EP_end"][0] > 0
    assert row["start.pos_team.id"][0] == row["end.pos_team.id"][0]


def test_a_declined_foul_does_not_move_the_ball():
    # ESPN ends the play where the declined foul would have put it (3rd & 5 at the 48 ends 1st & 10 at the 53)
    plays = _plays(401858221)
    at = plays["text"].str.contains("Ineligible Downfield on Pass declined").arg_true()[0]
    ends = plays.select("end.down", "end.distance", "end.yardsToEndzone").row(at)
    assert ends == plays.select("start.down", "start.distance", "start.yardsToEndzone").row(at + 1)


def test_a_score_filed_twice_does_not_score_twice():
    # the "Penalty" copy of Griffin's fumble return names no recovering team
    copies = _plays(401858261).filter(pl.col("text").str.contains(r"R\.Gunn III kickoff 63 yards.*TOUCHDOWN"))
    assert copies["orig_play_type"].to_list().count("Penalty") == 1
    assert copies["touchdown"].sum() == 1


def test_a_wiped_snap_stays_a_penalty():
    plays = pl.concat([_plays(g).select("orig_play_type", "type.text", "text") for g in (401862843, 401869969)])
    wiped = plays.filter((pl.col("orig_play_type") == "Penalty") & pl.col("text").str.contains("NO PLAY"))
    # one of them says "punt", "pass" or "rush" like a snap that stood
    assert wiped["text"].str.contains(r"\b(?:kickoff|punt|pass (?:in)?complete|rush)\b").any()
    assert set(wiped["type.text"]) == {"Penalty"}
