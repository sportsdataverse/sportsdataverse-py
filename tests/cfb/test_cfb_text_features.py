"""The play-text features of ``cfb_text_features`` on real ESPN texts, in all three name forms.

``REAL`` holds verbatim plays, keyed by what they show, as ``(play id, text)``: the 2025 games
``summary_401752746.json``, ``summary_401752844.json`` and the 2014 / 2022 / 2024 / 2005 fixtures
``summary_400547673_trimmed.json.gz``, ``summary_401424416.json``, ``summary_401645333.json`` and
``summary_252532751.json`` (``tests/cfb/fixtures/README.md``); the rest are 2025 FBS plays from ESPN's
core-v2 feed (games 401752699, 401752705, 401752706, 401752739, 401752766 and 401752872). The three name
forms are the vendor ``#N F.Last``, ESPN-plain ``First Last`` and ``Last,First``; no real text names the
kick crew in the ``First Last`` form (ESPN-plain kicks omit the holder and snapper), so that case is not
tested. The spot tests run the processor on two fixtures, where the side codes meet the team names.
"""

from __future__ import annotations

import gzip
import json
from functools import cache
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import _PENALTY_ENFORCED_RE, CFBPlayProcess, _penalty_accepted, _penalty_enforced
from sportsdataverse.cfb.cfb_text_features import (
    _INT_SPOT_RE,
    _PENALTY_FROM_RE,
    _RULING,
    TEXT_FEATURE_SCHEMA,
    _formation_cols,
    _kick_crew_cols,
    _penalty_player_col,
    _review_cols,
    _tackler_cols,
    _try_cols,
)

# a fixture's pregame odds or play order are not what these tests read
pytestmark = [
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning"),
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.PlayOrderWarning"),
]

FIX = Path(__file__).parent / "fixtures"

REAL = {
    "vendor_two_tacklers": (
        40175274622,
        "(14:15) No Huddle #4 M.Washington rush middle for 11 yards gain to the AUB39 (#17 X.Atkins; #97 B.Jamison-Travis), 1ST DOWN",
    ),
    "vendor_tackle_then_penalty": (
        40175274617,
        "(14:32) No Huddle-Shotgun #4 M.Washington rush right for 2 yards loss to the ARK33 (#17 X.Atkins; #0 R.Woodyard Jr.) PENALTY AUB Face Mask (#0 R.Woodyard Jr.) 15 yards from ARK35 to ARK50, 1ST DOWN. NO PLAY",
    ),
    "vendor_kick_crew": (
        40175274682,
        "(07:58) Shotgun #11 J.Arnold pass complete deep left to #8 C.Coleman caught at ARK00, for 23 yards to the ARK00 TOUCHDOWN, clock 07:52, 1ST DOWN #38 A.McPherson kick attempt good (H: #14 H.Kaak, LS: #44 R.Hughes)",
    ),
    "vendor_sack_review": (
        401752746435,
        '(05:57) No Huddle-Shotgun #12 A.Daniels sacked for loss of 3 yards to the ARK25 (#10 X.Sorey). The previous play is under automatic review - "Runner was out of bounds". CALL OVERTURNED. (Original Play: (05:57) No Huddle-Shotgun #12 A.Daniels rush right for 0 yards to the ARK22 (#10 X.Sorey; #97 Q.Rhodes Jr.))',
    ),
    "vendor_int": (
        401752746302,
        "(01:01) No Huddle-Shotgun #11 J.Arnold pass intercepted by #13 K.Walker at ARK11 #13 K.Walker return 89 yards to the AUB00 TOUCHDOWN, clock 00:48 #80 S.Starzyk kick attempt good (H: #37 D.Bale, LS: #30 A.Ngo)",
    ),
    "last_first_kick_crew": (
        401752844103965301,
        "Jai Patel 29 yd FG BLOCKED blocked by Ethan Hurkett (03:46) Patel,Jai field goal attempt from 29 yards NO GOOD blocked by Hurkett,Ethan (H: McCann,Riley, LS: OConnor,Michael), clock 03:46 recovered by RU Thompson,Jordan at IOWA23, End Of Play.",
    ),
    "first_last_two_tacklers": (
        400547673102924906,
        "BADIE, Sherman rush for 8 yards to the TLN38 (A.J. Wolf;Jeremy Cash), PENALTY TLN illegal shift 5 yards to the TLN25, NO PLAY.",
    ),
    "first_last_incomplete": (
        400547673103886904,
        "LEE, Tanner pass incomplete to RUSH, Xavier (Breon Borders), PENALTY DU pass interference (Breon Borders) 15 yards to the TLN32, 1ST DOWN TLN, NO PLAY. for a 1ST down",
    ),
    "first_last_tackler": (
        400547673104867802,
        "BADIE, Sherman rush for no gain to the TLN10 (Jonathan Jones), PENALTY TLN holding 5 yards to the TLN5, NO PLAY.",
    ),
    "first_last_penalty": (401424416101897601, "ALBANY Penalty, False Start (Kevin Singer) to the Alban 27"),
    "last_first_spaced_penalty": (
        401424416102917302,
        "Jones, Qualan rush for loss of 1 yard to the BAYLOR25, PENALTY ALBANY unnecessary roughness (Mistler, AJ) 15 yards to the BAYLOR41, NO PLAY, 1ST DOWN BAYLOR.",
    ),
    "plain_pat_note": (401424416101919603, "Craig Williams 4 Yd Run (Isaiah Hankins Kick)"),
    "first_last_int_2005": (
        252532751021,
        "Corey Bramlet pass intercepted by Josh Alexander at the LaMon30, Josh Alexander return 0 yards to the LaMon30, clock 08:21.",
    ),
    "last_first_penalty_from": (
        401645333101937501,
        "(06:29) PENALTY Owls Holding (Norfleet,Trace) 10 yards from Owls44 to Owls34. NO PLAY.",
    ),
    "digit_side_penalty_from": (
        401645333101985901,
        "(01:46) PENALTY Owls Holding 10 yards from 49ers31 to 49ers41, 1ST DOWN. NO PLAY.",
    ),
    "vendor_review_upheld": (
        401752766493,
        '(04:02) No Huddle-Shotgun #14 G.Stockton pass complete short right to #32 C.Jones caught at UGA29, for 2 yards to the UGA36 (#26 T.Smith), out of bounds. The previous play is under automatic review - "Short of the line to gain". CALL UPHELD',
    ),
    "last_first_two_tacklers": (
        401752739101857702,
        "(14:31) No Huddle-Shotgun Green,Taylen pass complete short right to Jones,Rohan caught at ARK41, for 17 yards to the TAMU44 (Sanford,Daymion; Brooks,Dalton) PENALTY ARK Pass Interference (Platt,Jaden) 15 yards from ARK39 to ARK24. NO PLAY.",
    ),
    "last_first_one_tackler": (
        401752706101937602,
        "(06:23) Shotgun Gibson,Jerrick rush middle for 0 yards to the UTE01 (Campbell,Neil) PENALTY UTE Offside. NO PLAY.",
    ),
    "last_first_int": (
        401752872104859101,
        "(14:16) Shotgun Lindsey,Drake pass intercepted by Marshall,Andrew at NEB35 QB hurried by Nwaneri,Williams PENALTY NEB Pass Interference (Jones,Donovan) 15 yards from MINN45 to NEB40, 1ST DOWN. NO PLAY.",
    ),
    "vendor_odd_names": (
        40175276667,
        "(08:56) #49 M.Shipley field goal attempt from 33 yards GOOD (H: #19 J.Bouwmeester, LS: #58 L.St. Louis), clock 08:53",
    ),
    "plain_penalty_yards_note": (
        401752705101915102,
        "Tennessee Penalty, Substitution Infraction (5 Yards) to the UGA 32",
    ),
    "plain_rush": (401752699101854301, "Caden Durham run for 6 yds to the LSU 27"),
    "vendor_spike": (401856661867, "No Huddle #6 T.Chambliss pass incomplete, Spike"),
    "vendor_xp_blocked": (
        40185825251,
        "No Huddle-Shotgun #12 A.Odom pass complete deep middle to #2 U.Hatcher caught at UConn00, for 40 yards to the UConn00 TOUCHDOWN, clock 11:45, 1ST DOWN #47 T.Woody kick attempt failed ( blocked by #9 Z.Saez) (H: #17 R.Belin, LS: #21 F.Brown Jr.) recovered by UConn #7 T.McKinstry at UConn02, out of bounds at UConn45",
    ),
    "summary_xp_blocked": (40185666992, "Denver Harper 24 Yd pass from Chris Parson (Nick Guagliano PAT blocked)"),
    "plain_xp_blocked_2016": (
        400869525102867401,
        "D'Eriq King pass complete to Steven Dunbar for 15 yds for a TD, (Ty Cummings PAT BLOCKED)",
    ),
    "vendor_declined_then_enforced": (
        401856663509,
        "(07:00) No Huddle-Shotgun #24 X.Edwards rush right for 4 yards gain to the UAPB31 (#58 J.Blanks; #25 B.Boulden) PENALTY Mizzou Holding declined Mizzou Holding (#66 L.Reichert) 10 yards from UAPB35 to UAPB45. NO PLAY",
    ),
    "vendor_offsetting": (
        40185668654,
        "(10:38) Shotgun #14 G.Stockton rush right for 4 yards gain to the UGA42, End Of Play PENALTY ARK Holding offsetting UGA Holding offsetting. NO PLAY",
    ),
    "vendor_declined_on_sack": (
        401752746460,
        "(03:06) No Huddle-Shotgun #10 T.Green sacked for loss of 4 yards to the ARK39 (#17 X.Atkins) PENALTY ARK Holding declined",
    ),
}


def _read(*keys: str, cols) -> list[dict]:
    """The ``cols`` expressions on the ``REAL`` texts ``keys``, one dict per text."""
    return pl.DataFrame({"text": [REAL[k][1] for k in keys]}).select(*cols).to_dicts()


@cache
def _processed(name: str) -> pl.DataFrame:
    summary = json.loads((FIX / name).read_text(encoding="utf-8"))
    proc = CFBPlayProcess(gameId=int(name.split("_")[1].split(".", maxsplit=1)[0]), join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame


def _play(name: str, key: str) -> dict:
    return _processed(name).filter(pl.col("id") == REAL[key][0]).to_dicts()[0]


def test_formation_and_out_of_bounds():
    keys = ("vendor_tackle_then_penalty", "vendor_two_tacklers", "last_first_one_tackler", "vendor_review_upheld")
    keys += ("last_first_kick_crew", "plain_rush")
    got = [(r["shotgun"], r["no_huddle"], r["out_of_bounds"]) for r in _read(*keys, cols=_formation_cols())]
    # "No Huddle-Shotgun", "No Huddle", "Shotgun", ", out of bounds.", a summary-prefixed kick, ESPN plain
    assert got == [(1, 1, 0), (0, 1, 0), (1, 0, 0), (1, 1, 1), (0, 0, 0), (0, 0, 0)]


def test_review():
    got = _read("vendor_review_upheld", "vendor_sack_review", "vendor_two_tacklers", cols=_review_cols())
    assert [(r["replay_or_challenge"], r["replay_or_challenge_result"]) for r in got] == [
        (1, "upheld"),
        (1, "reversed"),  # "CALL OVERTURNED. (Original Play: ...)"
        (0, None),
    ]


def test_kick_crew():
    got = _read("vendor_kick_crew", "vendor_odd_names", "last_first_kick_crew", "plain_rush", cols=_kick_crew_cols())
    assert [(r["holder_player_name"], r["long_snapper_player_name"]) for r in got] == [
        ("H.Kaak", "R.Hughes"),
        ("J.Bouwmeester", "L.St. Louis"),
        ("McCann,Riley", "OConnor,Michael"),
        (None, None),
    ]


def test_tacklers():
    keys = (
        "vendor_two_tacklers",
        "vendor_tackle_then_penalty",  # the penalized tackler is named again after PENALTY
        "last_first_two_tacklers",
        "last_first_one_tackler",
        "first_last_two_tacklers",  # "(A.J. Wolf;Jeremy Cash)", no space after ";"
        "first_last_tackler",
        "first_last_incomplete",  # the pass defender, not a tackler
        "vendor_sack_review",  # the sacker
        "vendor_kick_crew",  # "(H: ..., LS: ...)"
        "plain_pat_note",  # "(Isaiah Hankins Kick)"
        "plain_penalty_yards_note",  # "(5 Yards)" follows the penalty
    )
    got = [
        (r["text_tackler_1_player_name"], r["text_tackler_2_player_name"]) for r in _read(*keys, cols=_tackler_cols())
    ]
    assert got == [
        ("X.Atkins", "B.Jamison-Travis"),
        ("X.Atkins", "R.Woodyard Jr."),
        ("Sanford,Daymion", "Brooks,Dalton"),
        ("Campbell,Neil", None),
        ("A.J. Wolf", "Jeremy Cash"),
        ("Jonathan Jones", None),
        (None, None),
        (None, None),
        (None, None),
        (None, None),
        (None, None),
    ]


def test_penalty_player():
    keys = (
        "vendor_tackle_then_penalty",
        "last_first_two_tacklers",
        "last_first_penalty_from",
        "last_first_spaced_penalty",  # "(Mistler, AJ)"
        "first_last_penalty",  # "ALBANY Penalty, False Start (Kevin Singer)"
        "first_last_incomplete",
        "plain_penalty_yards_note",
        "digit_side_penalty_from",  # a team foul: no name
    )
    got = [r["text_penalty_player_name"] for r in _read(*keys, cols=[_penalty_player_col()])]
    assert got == [
        "R.Woodyard Jr.",
        "Platt,Jaden",
        "Norfleet,Trace",
        "Mistler, AJ",
        "Kevin Singer",
        "Breon Borders",
        None,
        None,
    ]


def test_spot_regexes():
    """The side code and yard line each spot regex reads, before the side is resolved."""

    def spot(pattern: str, *keys: str) -> list[tuple]:
        cols = [_RULING.str.extract(pattern, 1).alias("tok"), _RULING.str.extract(pattern, 2).alias("yd")]
        return [(r["tok"], r["yd"]) for r in _read(*keys, cols=cols)]

    assert spot(_INT_SPOT_RE, "vendor_int", "last_first_int", "first_last_int_2005", "vendor_two_tacklers") == [
        ("ARK", "11"),
        ("NEB", "35"),
        ("LaMon", "30"),  # "intercepted by Josh Alexander at the LaMon30"
        (None, None),
    ]
    assert spot(
        _PENALTY_FROM_RE, "vendor_tackle_then_penalty", "last_first_penalty_from", "digit_side_penalty_from"
    ) == [
        ("ARK", "35"),
        ("Owls", "44"),
        ("49ers", "31"),
        # ESPN-plain penalties give only the "to" spot ("to the Alban 27")
    ]
    assert spot(_PENALTY_FROM_RE, "first_last_penalty") == [(None, None)]


def test_processor_spots_and_dtypes():
    """The processor's frame: every column at its dtype, the spots as yards from the offense's target end zone."""
    vendor = _processed("summary_401752746.json")
    assert {c: vendor.schema[c] for c in TEXT_FEATURE_SCHEMA} == TEXT_FEATURE_SCHEMA
    # Auburn snaps at ARK15 and is picked at ARK11; an Auburn foul is enforced from ARK35, Arkansas' own 35
    assert _play("summary_401752746.json", "vendor_int")["int_spot_yardline"] == 11
    tackle = _play("summary_401752746.json", "vendor_tackle_then_penalty")
    assert (tackle["penalty_from_yardline"], tackle["start.yardsToEndzone"]) == (65, 65)
    # the Owls' own 44 and Charlotte's own 31, each the offense's side
    assert _play("summary_401645333.json", "last_first_penalty_from")["penalty_from_yardline"] == 56
    assert _play("summary_401645333.json", "digit_side_penalty_from")["penalty_from_yardline"] == 69


def test_spike_and_blocked_try():
    keys = ("vendor_spike", "vendor_xp_blocked", "summary_xp_blocked", "plain_xp_blocked_2016", "plain_rush")
    keys += ("vendor_two_tacklers",)
    got = [(r["qb_spike"], r["xp_blocked"], r["xp_block_player_name"]) for r in _read(*keys, cols=_try_cols())]
    assert got == [
        (True, False, None),
        (False, True, "Z.Saez"),  # "kick attempt failed ( blocked by #9 Z.Saez)"
        (False, True, None),  # the scoring-summary form names no blocker
        (False, True, None),
        (False, False, None),
        (False, False, None),
    ]
    # the Fox / CBS ("X spikes the ball.") and Yahoo ("X spiked the ball") adapters' words, 2026 raw
    adapters = pl.DataFrame({"text": ["Hendrick Brooks spikes the ball.", "Jake Smith spiked the ball", "Smith rush"]})
    assert adapters.select(*_try_cols())["qb_spike"].to_list() == [True, True, False]
    older = pl.DataFrame(
        {
            "text": [
                "Extra point by Ben Jones (PU) is blocked.",  # 2004
                "RIPPA, Garrison PAT kick attempt blocked, blocked by RILEY, Quincy.",  # 2021-24's form
                # 2024, the whole text: the blocker was offside, the try replayed, so no blocked try
                "RIPPA, Garrison PAT kick attempt blocked, blocked by RILEY, Quincy. PENALTY LOU Offsides on RILEY, "
                "Quincy enforced half the distance from the goal, 2 yards from the LOU3 to the LOU1. NO PLAY (replay the "
                "down).",
                "Knahlij Harrell 0 Yd Return of Blocked Punt (John Love Kick)",  # a blocked punt, not the try
            ]
        }
    ).select(*_try_cols())
    assert older.select("xp_blocked", "xp_block_player_name").rows() == [
        (True, None),
        (True, "RILEY, Quincy"),
        (False, None),
        (False, None),
    ]


def test_a_declined_or_offsetting_foul_enforces_no_yards_unless_another_is_enforced():
    after_last = pl.col("text").str.replace(r"(?is)^.*(?:declined|off-?setting)", "")
    keys = ("vendor_declined_then_enforced", "vendor_offsetting", "vendor_declined_on_sack")
    got = _read(*keys, cols=[after_last.str.contains(_PENALTY_ENFORCED_RE).alias("enforced")])
    assert [r["enforced"] for r in got] == [True, False, False]
    # through the processor (2007 / 2008 / 2010 fixtures): a declined foul on a sack moves no yards (it read the
    # sack's 10 / 6 before), and an accepted foul listed before a declined one keeps its 13 (the offense's: -13)
    got = {
        name: _gz_processed(name).filter(pl.col("id") == pid)["yds_penalty"].item()
        for name, pid in (
            ("summary_272650152_trimmed.json.gz", 272650152152),  # "... Clemson penalty illegal procedure declined."
            ("summary_282410024_trimmed.json.gz", 282410024182),  # "... Oregon St penalty holding declined."
            ("summary_303102638_trimmed.json.gz", 303102638056),  # "SMU penalty 13 yard personal foul accepted, ..."
        )
    }
    assert list(got.values()) == [0, 0, -13]
    # an integer like the other yardages (a String through 2026: the regex extract was never cast)
    assert _gz_processed("summary_303102638_trimmed.json.gz").schema["yds_penalty"] == pl.Int64


@cache
def _gz_processed(name: str) -> pl.DataFrame:
    summary = json.loads(gzip.decompress((FIX / name).read_bytes()))
    proc = CFBPlayProcess(gameId=int(name.split("_")[1]), join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame


def test_yds_penalty_is_signed_by_the_fouling_side():
    """Enforced yards are positive when the defense fouled and negative when the offense did (owner 2026-12-15).

    The text's own sign follows no rule: before 2014 it is always positive, and 2014-24's "(-10 Yards)" is not the
    fouling side either. penalty_yards_signed is the same value, 0 when there is none.
    """
    frame = pl.concat(
        [
            _gz_processed(name).select(_SIGN_COLS)
            for name in (
                "summary_272650152_trimmed.json.gz",
                "summary_282410024_trimmed.json.gz",
                "summary_303102638_trimmed.json.gz",
            )
        ]
        + [_processed("summary_401752746.json").select(_SIGN_COLS)]
    )
    moved = frame.filter((pl.col("penalty_flag") == True) & (pl.col("yds_penalty") != 0))  # noqa: E712
    by_def = moved.filter(pl.col("penalized_team") == pl.col("def_pos_team"))
    by_off = moved.filter(pl.col("penalized_team") == pl.col("pos_team"))
    assert by_def.height + by_off.height == moved.height
    assert by_def.height > 0 and by_off.height > 0
    assert (by_def["yds_penalty"] > 0).all()
    assert (by_off["yds_penalty"] < 0).all()
    assert frame["penalty_yards_signed"].to_list() == frame["yds_penalty"].fill_null(0).to_list()
    # "SMU penalty 13 yard personal foul accepted, ..." (2010): SMU had the ball
    assert frame.filter(pl.col("id") == 303102638056)["yds_penalty"].item() == -13


_SIGN_COLS = ["id", "penalty_flag", "yds_penalty", "penalty_yards_signed", "penalized_team", "pos_team", "def_pos_team"]


# Real texts whose enforced foul a "text after the last marker" rule alone gets wrong (#1544 review), as
# (text, enforced): 2014-24 lists the enforced foul first; a review note repeats a declined foul; an offsetting
# foul states its own yardage; "10 yards after the change of possession".
_ENFORCEMENT_FORMS = [
    (
        "Wolford, J pass incomplete to Dortch, G, PENALTY GT pass interference (Austin, Law.) 15 yards to the GT6, "
        "1ST DOWN WF, NO PLAY, PENALTY GT roughing passer declined.",
        True,
    ),
    (
        "(08:20) No Huddle-Shotgun #2 D.Lipovski pass incomplete deep right to #8 M.Kuehner thrown to UC13 PENALTY UC "
        "Pass Interference (#6 R.Dorilas) 15 yards from UC45 to UC30, 1ST DOWN. NO PLAY. The previous play is under "
        'automatic review - "Pass completion". CALL OVERTURNED. (Original Play: (08:20) No Huddle-Shotgun #2 '
        "D.Lipovski pass complete deep right to #8 M.Kuehner caught at UC13, for 32 yards to the UC13, End Of Play, "
        "1ST DOWN, PENALTY UC Pass Interference declined)",
        True,
    ),
    ("Taylor Lamb pass incomplete APPALACHIAN ST Penalty, holding off-setting (-13 Yards) to the AppSt 14", False),
    (
        "(05:00) CHITTENDEN, Caden kickoff 58 yards from the NLV35 to the HOU7, MASSEY, Bryan returned 27 yards to "
        "the HOU34 (EGBASE, Ose), clock 04:51. PENALTY HOU Holding on YOUNG, Koby declined HOU Unnecessary Roughness "
        "on WILLIAMS, Devan enforced half the distance from the goal, 10 yards after the change of possession from "
        "the HOU20 to the HOU10. NO PLAY (replay the down).",
        True,
    ),
    # the feed cut the second "off-setting" off: an offsetting pair, nothing enforced
    (
        "Conner Smith pass complete to Marquise Law for a loss of 5 yards, fumbled, forced by Josh Wade, "
        "recovered by SDSt Jake Fely at the ColSt 14, SAN DIEGO ST penalty 0 yard personal foul off-setting "
        "accepted, SAN DIEGO ST penalty 0 yard personal foul off-setti",
        False,
    ),
    # the only declined foul sits in the overturned call's note
    (
        "(06:12) Shotgun #10 C.Johnson rush right for 8 yards loss to the SU22 lateral to #6 T.Holly for 0 yards "
        "to the SU22 fumbled by #6 T.Holly at SU22 recovered by HOU #12 S.Fotu at SU22, End Of Play. The previous"
        ' play is under automatic review - "Backwards pass". CALL OVERTURNED. (Original Play: (06:12) Shotgun #10'
        " C.Johnson pass incomplete short right to #6 T.Holly thrown to SU22 QB hurried by #1 J.Yates PENALTY SU "
        "Chop Block declined)",
        False,
    ),
    # a 0-yard foul the text calls accepted is enforced
    (
        "Kawaun Jakes sacked by Ryan Carrethers for a loss of 8 yards to the WKent 21, WESTRN KENTUCKY penalty "
        "face mask declined, WESTRN KENTUCKY penalty 0 yard intentional grounding on Kawaun Jakes accepted.",
        True,
    ),
    # the same two fouls the other way round (no release row lists them so)
    (
        "WESTRN KENTUCKY penalty 0 yard intentional grounding on Kawaun Jakes accepted, "
        "WESTRN KENTUCKY penalty face mask declined.",
        True,
    ),
]


def test_penalty_enforcement_reads_each_penalty_clause_and_the_ruling():
    frame = pl.DataFrame({"text": [t for t, _ in _ENFORCEMENT_FORMS]})
    assert frame.select(_penalty_enforced())[:, 0].to_list() == [e for _, e in _ENFORCEMENT_FORMS]


def test_penalty_accepted_counts_each_team_penalty_once():
    """The one rule the team box, the situational stats and the box parity check count by."""
    mixed = "PENALTY WIS Offside declined ORE Personal Foul (#72 I.Laloulu) 15 yards from WIS05 to WIS20"
    rows = [  # flag, declined, offset, text, counts
        (True, False, False, "PENALTY BYU False Start 5 yards to the BYU20", True),
        (True, None, None, "PENALTY BYU False Start 5 yards to the BYU20", True),
        (True, True, False, mixed, True),
        (True, True, False, "PENALTY WIS Offside declined", False),
        (True, False, True, "TROY penalty 0 yard personal foul off-setting accepted", False),
        (True, True, False, None, False),
        (False, False, False, "run for 3 yards", False),
        (None, False, False, "run for 3 yards", False),
        # the feed lists the enforced foul again as the next row: counted there
        (True, True, False, mixed, False),
        (True, False, False, "PENALTY ORE Personal Foul (#72 I.Laloulu) 15 yards from WIS05 to WIS20", True),
        # ... also without the spots (2025, 401778308855 and its next row)
        (
            True,
            True,
            False,
            "PENALTY WSU Personal Foul (#17 J.Smith) USU Personal Foul (#72 G.Maile) WSU Holding declined 27 yards from "
            "WSU23 to WSU26, 1ST DOWN. NO PLAY",
            False,
        ),
        (
            True,
            False,
            False,
            "PENALTY WSU Personal Foul (#17 J.Smith) and USU Personal Foul (#72 G.Maile) 1ST DOWN USU",
            True,
        ),
        # the next row is another foul
        (True, True, False, mixed, True),
        (True, False, False, "PENALTY ORE Holding (#72 I.Laloulu) 10 yards from WIS20 to WIS30", True),
    ]
    names = ["penalty_flag", "penalty_declined", "penalty_offset", "text", "counts"]
    frame = pl.DataFrame(rows, schema=names, orient="row")
    assert frame.select(_penalty_accepted())[:, 0].to_list() == frame["counts"].to_list()


def _accepted(rows: list[tuple]) -> list[bool]:
    frame = pl.DataFrame(rows, schema=["penalty_flag", "penalty_declined", "penalty_offset", "text"], orient="row")
    return frame.select(_penalty_accepted())[:, 0].to_list()


def test_penalty_accepted_counts_a_foul_listed_on_three_rows_once():
    """2026, 401858252751 / ...760 / ...768: one Syracuse face mask, so ESPN's box says 8 for 84 and not 9 for 86."""
    first = (
        "No Huddle-Shotgun #23 C.Bowers rush middle for 71 yards gain to the Syr 00 TOUCHDOWN, clock "
        "11:52, 1ST DOWN #98 J.O'Connor kick attempt good (H: #49 T.Warner, LS: #59 D.Laganga) #98 "
        "J.O'Connor kick attempt good (H: #49 T.Warner, LS: #59 D.Laganga) PENALTY #98 J.O'Connor "
        "kick attempt good (H: #49 T.Warner, LS: #59 D.Laganga) PENALTY Syr  Offside declined #98 "
        "J.O'Connor kick attempt good (H: #49 T.Warner, LS: #59 D.Laganga) PENALTY Syr  Offside "
        "declined Syr  Face Mask #98 J.O'Connor kick attempt good (H: #49 T.Warner, LS: #59 "
        "D.Laganga) PENALTY Syr  Offside declined Syr  Face Mask 2 yards from Syr 03 to Syr 01"
    )
    second = "PENALTY Syr  Offside declined Syr  Face Mask  15 yards from UConn35 to UConn50. NO PLAY"
    third = "PENALTY Syr  Face Mask  15 yards from UConn35 to UConn50. NO PLAY"
    rows = [(True, True, False, first), (True, True, False, second), (True, False, False, third)]
    assert _accepted(rows) == [False, False, True]
    # a run that ends on a mixed row counts there; another declined foul or another player is another penalty
    assert _accepted(rows[:2]) == [False, True]
    assert _accepted([rows[0], (True, True, False, second.replace("Offside", "Holding"))]) == [True, True]
    named = "PENALTY WIS Holding declined WIS Face Mask (#11 T.Ashcraft) 15 yards from WIS42 to WIS27"
    other = "PENALTY WIS Holding declined WIS Face Mask (#12 B.Smith) 15 yards from WIS27 to WIS13"
    assert _accepted([(True, True, False, named), (True, True, False, other)]) == [True, True]


def test_penalty_accepted_counts_no_nfl_play_that_also_declines_or_offsets_a_foul():
    """Real NFL rows (espn_nfl_pbp): the situational stats read the rule on an NFL frame, where ``penalized_team`` is
    the first foul's team."""
    catch = (  # 2005, 251023034: the play's only foul is declined, "6 yards after catch" enforces nothing
        "(12:58) P.Manning pass to R.Wayne to HOU 30 for 18 yards (J.Simmons).\r\nPenalty on "
        "HOU-R.Smith, Defensive Offside, declined. (6 yards after catch.)"
    )
    face_mask = (  # 2018, 4010307772602
        "(10:11) T.Morstead punts 49 yards to ATL 26, Center-Z.Wood. J.Hardy to ATL 32 for 6 yards "
        "(C.Robertson). PENALTY on NO-J.Hardee, Face Mask (15 Yards), 15 yards, enforced at ATL 32. "
        "Penalty on NO-Z.Wood, Offensive Holding, declined."
    )
    holding = (  # 2005, 2509180293525
        "(7:02) J.Miller punts 53 yards to CAR 23, Center-L.Paxton. S.Smith for 77 yards, TOUCHDOWN "
        "NULLIFIED by Penalty.\r\nPENALTY on CAR-R.Smart, Offensive Holding, 10 yards, enforced at CAR "
        "25.\r\nPenalty on CAR-R.Manning, Offensive Holding, declined."
    )
    assert _accepted([(True, True, False, t) for t in (catch, face_mask, holding)]) == [False, False, False]
    plain = "PENALTY on HOU-R.Smith, Defensive Offside, 5 yards, enforced at HOU 30 - No Play."
    assert _accepted([(True, False, False, plain)]) == [True]
    # the catch yardage is no enforcement wherever the sentence stands
    assert (
        pl.DataFrame({"text": ["Defensive Offside, declined. (6 yards after catch.)"]})
        .select(_penalty_enforced())
        .item()
        is False
    )


def test_penalty_accepted_counts_a_foul_repeated_on_two_plain_rows_once():
    """The feed lists a play's foul again as its own "PENALTY ..." row; the last row of the pair counts."""
    play = (  # 2025, 401762500693, then 401762500697
        "(11:33) No Huddle-Shotgun #17 B.Tennison rush right for 12 yards gain to the USF21 (#25 "
        "Z.Hamilton), out of bounds, 1ST DOWN, PENALTY UTSA UNR: Unnecessary Roughness (#73 D.Allen) 15 "
        "yards from USF21 to USF36"
    )
    alone = "PENALTY UTSA UNR: Unnecessary Roughness (#73 D.Allen) 15 yards from USF21 to USF36"
    assert _accepted([(True, False, False, play), (True, False, False, alone)]) == [False, True]
    kick = (  # 2026, 40185846575, the row after 40185846570: the bare row came first
        "#49 M.Diomede kickoff 65 yards to the Illini00 #21 A.Laughery return 11 yards to the Illini11 "
        "(#21 B.Jones) PENALTY Illini UNS: Unsportsmanlike Conduct (#83 K.Feagin) 5 yards from Illini11 "
        "to Illini06"
    )
    uns = "PENALTY Illini UNS: Unsportsmanlike Conduct (#83 K.Feagin) 5 yards from Illini11 to Illini06. NO PLAY"
    assert _accepted([(True, False, False, uns), (True, False, False, kick)]) == [False, True]
    assert _accepted([(True, False, False, play), (True, False, False, "\r\n" + alone)]) == [False, True]
    run = [(True, False, False, play), (True, False, False, alone), (True, False, False, alone)]
    assert _accepted(run) == [False, False, True]
    # a row with another foul too is never dropped, and a row that doesn't count repeats nothing
    both = play + " PENALTY USF Holding (#1 A.Bell) 10 yards from USF36 to USF26"
    assert _accepted([(True, False, False, both), (True, False, False, "PENALTY" + both.rsplit("PENALTY", 1)[1])]) == [
        True,
        True,
    ]
    first = "PENALTY USF Holding (#1 A.Bell) 10 yards from USF36 to USF26"
    last = first + " " + alone
    assert _accepted([(True, False, False, alone), (True, False, False, last)]) == [True, True]
    assert _accepted([(True, False, False, play), (True, True, False, alone + " declined")]) == [True, False]
    # two fouls on consecutive rows are two penalties (2026, 401860918686 / ...690)
    uns = "PENALTY COLO UNS: Unsportsmanlike Conduct (#11 D.Robinson) 15 yards from FRES14 to FRES29. NO PLAY"
    start = "PENALTY COLO False Start (#73 B.Hales) 5 yards from FRES29 to FRES34. NO PLAY"
    assert _accepted([(True, False, False, uns), (True, False, False, start)]) == [True, True]
    # a whole play filed twice with other words (2025, 401752679104875201 / ...203) is not this rule's to drop
    filed = (
        "(12:47) Shotgun Berlowitz,Blaze pass intercepted by at CSU12 PENALTY CSU Pass Interference "
        "(Tucker,Canii) 10 yards from CSU29 to CSU19, 1ST DOWN. NO PLAY."
    )
    again = (
        "(12:47) Shotgun Berlowitz,Blaze pass intercepted by Cook,Knai at CSU12 PENALTY CSU Pass "
        "Interference (Tucker,Canii) 10 yards from CSU29 to CSU19, 1ST DOWN. NO PLAY."
    )
    assert _accepted([(True, False, False, filed), (True, False, False, again)]) == [True, True]


def test_penalty_accepted_drops_a_foul_only_an_overturned_calls_note_names():
    """2026, 401864505562: the overturned note ends in a bare "PENALTY)"; ESPN's box has UTEP at 4 and not 5."""
    note = (
        "(02:14) No Huddle-Shotgun #1 E.Colson Jr. pass incomplete short left to #3 J.Smith thrown to "
        'TSU47 broken up by #20 D.Jones. The previous play is under automatic review - "Incomplete pass".'
        " CALL OVERTURNED. (Original Play: (02:14) No Huddle-Shotgun #1 E.Colson Jr. pass incomplete "
        "short left to #3 J.Smith thrown to UTEP47 broken up by #20 D.Jones PENALTY)"
    )
    # the review's label is no foul (2025, 401762860224); 2021's note in capitals keeps its foul (401282224101948405)
    label = (
        '1ST DOWN. The previous play is under automatic review - "Penalty enforcement". CALL OVERTURNED. (Original Play: '
        "(11:33) No Huddle-Shotgun #12 H.Hesson pass complete deep left to #8 K.Perry caught at MIA37, for 20 yards to "
        "the MIA37 (#4 A.Smith), 1ST DOWN, PENALTY TOL Targeting (#4 A.Smith) 15 yards from MIA37 to TOL48, 1ST DOWN)"
    )
    upheld = (  # 2025, 401756951246
        'for 7 yards to the CIN29 (#2 T.Stukes). The previous play is under automatic review - "Penalty enforcement". '
        "CALL UPHELD"
    )
    assert _accepted([(True, False, False, upheld)]) == [False]
    capitals = "T.Chambers for 68 yards. (OVERTURNED PLAY: pass complete PENALTY FIU Illegal Forward Pass 5 yards)."
    assert _accepted([(True, False, False, label), (True, False, False, capitals)]) == [False, True]
    # a foul the text names after the note is the ruling's own (2023, 401531386104897606)
    after = "(OVERTURNED PLAY:). PENALTY UAB Pass Interference on MCWILLIAMS, Mac enforced 15 yards to the UAB19"
    assert _accepted([(True, False, False, after)]) == [True]
    kick = "(Original Play: pass complete (#8 A.B)) PENALTY UTSA Holding 10 yards from USF21 to USF31"
    assert _accepted([(True, False, False, kick)]) == [True]
    ruled = "PENALTY UTEP Holding 8 yards from UTEP17 to UTEP09. NO PLAY. CALL OVERTURNED. (Original Play: PENALTY UTEP Holding)"
    assert _accepted([(True, False, False, note), (True, False, False, ruled)]) == [False, True]


def test_load_cfb_pbp_hook_publishes_yds_penalty_int64(monkeypatch):
    import sportsdataverse.cfb._season_type as season_type
    from sportsdataverse.cfb.cfb_player_slots import _load_cfb_pbp_post_hook

    monkeypatch.setattr(season_type, "_attach_season_type", lambda df: df)
    # a load mixing a pre-#1544 season (integers as text) with a later one comes back String from diagonal_relaxed
    out = _load_cfb_pbp_post_hook(pl.DataFrame({"yds_penalty": ["15", "-5", None]}))
    assert out.schema["yds_penalty"] == pl.Int64
    assert out["yds_penalty"].to_list() == [15, -5, None]
    # a season built before the text flags has none of them: they come back null, in their documented dtypes
    assert {c: out.schema[c] for c in ("qb_spike", "xp_blocked", "xp_block_player_name")} == {
        "qb_spike": pl.Int64,
        "xp_blocked": pl.Int64,
        "xp_block_player_name": pl.String,
    }
    assert out["qb_spike"].null_count() == 3


def test_out_of_bounds_is_the_ball_carriers_not_the_kicks():
    """nflfastR's out_of_bounds: a returner pushed out counts, a kick that went out (punt_oob) does not."""
    kick = _processed("summary_401752746.json").filter(pl.col("id") == 401752746402).to_dicts()[0]
    # "#37 D.Bale punt 17 yards to the ARK43 blocked by #35 J.Jones, out of bounds at ARK..."
    assert (kick["punt_oob"], kick["out_of_bounds"]) == (True, 0)
    ret = _processed("summary_401752753.json").filter(pl.col("id") == 401752753549).to_dicts()[0]
    # "#37 D.Bale kickoff 67 yards to the MSU23 #6 D.Booth return 17 yards to the MSU40 (#47 M.Lassiter), out of bounds"
    assert (ret["kickoff_oob"], ret["out_of_bounds"]) == (False, 1)


# Real review texts from ESPN's CFB feed (cfbfastR-cfb-raw), one per way the ruling is written, and the result read
_REVIEWS = [
    # 401411095 104925104
    (
        "No Huddle-Shotgun Brice,Chase pass incomplete short middle to Horn,Christan broken up by Duck,Storm, 1ST DOWN, "
        "PENALTY UNC Pass Interference (Grimes,Tony), 1ST DOWN. NO PLAY. The previous play is under review. The ruling "
        "on the field stands.",
        "upheld",
    ),
    # 401308836 104977704: the ruling and the "(OVERTURNED PLAY: ...)" reprint of the call it reversed
    (
        "Mayer,AJ pass incomplete broken up by Rush,Turan QB hurried by Rush,Turan PENALTY MIA Holding 10 yards from "
        "EMU47 to MIA43. NO PLAY. The previous play is under review. The ruling on the field has been overturned. The "
        "pass was incomplete (OVERTURNED PLAY: (02:33) #10 A.Mayer sacked for loss of 13 yards to the MIA40 (#99 "
        "T.Rush), fumble by #10 A.Mayer recovered by EMU #27 D.Carter at MIA40 #27 D.Carter return 3 yards to the "
        "MIA37, End Of Play PENALTY MIA Holding declined).",
        "reversed",
    ),
    # 401282617 104947801
    (
        "(05:24) Cooper,Zerrick pass intercepted by Brownlee,Jarvis at FSU29 QB hurried by DeLoach,Kalen, End Of Play "
        "PENALTY FSU Targeting (DeLoach,Kalen) 15 yards from FSU38 to FSU23, 1ST DOWN. NO PLAY. The previous play is "
        "under review. The ruling on the field is confirmed.",
        "confirmed",
    ),
    # 401628427 103939301: a review with no ruling stated is nflfastR's "denied"
    (
        "(06:23) No Huddle-Shotgun Bullock,Evan pass intercepted by Johnson,Jayden at ARK00 Johnson,Jayden return 39 "
        "yards to the ARK39 (Christman,Hayden) PENALTY ARK Targeting (Geffrard,Ian) 13 yards from ARK26 to ARK13, 1ST "
        'DOWN. NO PLAY. The previous play is under automatic review - "".',
        "denied",
    ),
]


_REVIEWS += [
    # 313370228 028: "overtuned" (sic)
    (
        "Logan Thomas pass incomplete to Jarrett Boykin.  Play reviewed and overtuned (originally ruled a 3-yard completion).",
        "reversed",
    ),
]


def test_offsetting_penalties_note_is_no_review():
    """401643784 103946701: "result of the play stands" after offsetting penalties is no replay review."""
    text = (
        "Seth Henigan pass complete to Brendan Doyle for 4 yds for a TD PENALTY TRO Roughing the Passer on LEE, Phillip "
        "MEM Unsportsmanlike Conduct , Offsetting deadball penalties, result of the play stands. (Caden Costa KICK)"
    )
    got = pl.DataFrame({"text": [text]}).with_columns(_review_cols()).row(0, named=True)
    assert (got["replay_or_challenge"], got["replay_or_challenge_result"]) == (0, None)


def test_text_after_an_original_play_reprint_is_still_read():
    """401754571 333: the PAT after "(Original Play: ...)" keeps its kick crew; only the reprint is dropped."""
    text = (
        "(04:01) No Huddle-Shotgun #10 H.King pass complete short left to #17 J.Beetham caught at SU11, for 13 yards to "
        'the SU00 TOUCHDOWN, clock 04:09, 1ST DOWN. The previous play is under automatic review - "Runner broke the '
        'plane". CALL OVERTURNED. (Original Play: (04:01) No Huddle-Shotgun #10 H.King pass complete short left to #17 '
        "J.Beetham caught at SU11, for 12 yards to the SU01 (#23 D.Grant), 1ST DOWN) #33 A.Birr kick attempt good (H: "
        "#47 M.Nichols, LS: #49 R.Thomas)"
    )
    got = pl.DataFrame({"text": [text]}).with_columns(_kick_crew_cols()).row(0, named=True)
    assert (got["holder_player_name"], got["long_snapper_player_name"]) == ("M.Nichols", "R.Thomas")


@pytest.mark.parametrize(("text", "expected"), _REVIEWS)
def test_review_ruling_in_every_written_form(text, expected):
    got = pl.DataFrame({"text": [text]}).with_columns(_review_cols()).row(0, named=True)
    assert (got["replay_or_challenge"], got["replay_or_challenge_result"]) == (1, expected)


# Real texts and the out_of_bounds the ball carrier's rule reads (before the kick exclusion)
_OOB = [
    # 252440041 029: the hyphenated form
    ("Matt Bonislawski rush for 4 yards to the CCQ 31 out-of-bounds for a 1ST DOWN.", 1),
    # 292830153 155: a penalty named for the kick going out
    ("NORTH CAROLINA penalty 5 yard Kickoff Out of Bounds accepted, no play.", 0),
    # 401752746 435: the review's reason, not the ruling, says out of bounds
    (REAL["vendor_sack_review"][1], 0),
]


@pytest.mark.parametrize(("text", "expected"), _OOB)
def test_out_of_bounds_reads_the_carrier_not_a_penalty_or_review_reason(text, expected):
    got = pl.DataFrame({"text": [text]}).with_columns(_formation_cols()).row(0, named=True)
    assert got["out_of_bounds"] == expected


def test_load_cfb_pbp_hook_publishes_play_ids_int64(monkeypatch):
    import sportsdataverse.cfb._season_type as season_type
    from sportsdataverse.cfb.cfb_player_slots import _load_cfb_pbp_post_hook

    monkeypatch.setattr(season_type, "_attach_season_type", lambda df: df)
    # 2006-09, 2011, 2012, 2014 and 2016 publish the play and team ids as integer strings; a multi-season load
    # comes back String from diagonal_relaxed
    out = _load_cfb_pbp_post_hook(
        pl.DataFrame(
            {
                "id": ["262420194101849901", None],
                "sequenceNumber": ["101849901", "7"],
                "start.team.id": ["2", "2"],
                "end.team.id": ["2", None],
            }
        )
    )
    ids = ("id", "sequenceNumber", "start.team.id", "end.team.id")
    assert {c: out.schema[c] for c in ids} == dict.fromkeys(ids, pl.Int64)
    assert out["id"].to_list() == [262420194101849901, None]
