"""Plays ESPN types by the fumble that followed: the throw, the pick or the fumbled snap has to come from the words.

Each row is a real play's text and ESPN's own type for it, from 2008 to 2026, written over plain runs of one stored
game (401772921, GB @ DAL, 2025 week 4), so the wording and the type are the only things under test.
"""

import gzip
import json
from functools import lru_cache
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl import NFLPlayProcess

GAME = Path(__file__).parent / "fixtures" / "summary_401772921_trimmed.json.gz"
OWN, LOST = ("9", "Fumble Recovery (Own)"), ("29", "Fumble Recovery (Opponent)")
RETURNED, FUMBLE = ("39", "Fumble Return Touchdown"), ("69", "Fumble")

PICKED = {"pass": True, "int": True, "completion": False}
THROWN_AWAY = {"pass": True, "int": False, "completion": False}
CAUGHT = {"pass": True, "pass_attempt": True, "completion": True, "int": False}
SNAP = {"pass": False, "rush": True, "yds_rushed": 0}

PLAYS = [
    # 290118022, 2008
    (
        "(Shotgun) D.McNabb pass deep middle intended for B.Celek INTERCEPTED by A.Francisco at ARZ 42. A.Francisco to "
        "PHI 31 for 27 yards (D.Jackson). FUMBLES (D.Jackson), RECOVERED by PHI-J.Runyan at PHI 25. J.Runyan to PHI 25 "
        "for no gain (K.Dansby).",
        LOST,
        PICKED,
    ),
    # 401772938, 2025
    (
        "(Shotgun) K.Murray pass deep middle intended for M.Harrison INTERCEPTED by C.Bryant at SEA 32. C.Bryant to SEA "
        "47 for 15 yards (H.Froholdt). FUMBLES (H.Froholdt), RECOVERED by ARZ-T.Benson at SEA 47.",
        OWN,
        PICKED,
    ),
    # 401772981, 2025: the passer fumbled, picked it up and threw it away
    (
        "(Shotgun) J.Love to CHI 33 for -5 yards. FUMBLES, and recovers at CHI 33. J.Love pass incomplete deep left.",
        OWN,
        THROWN_AWAY,
    ),
    # 401772774, 2025: a catch, then the defense scored on the fumble
    (
        "(Shotgun) J.Flacco pass short right to N.Fant to CIN 33 for 5 yards (B.Echols). FUMBLES (B.Echols), RECOVERED "
        "by PIT-J.Pierre at CIN 34. J.Pierre for 34 yards, TOUCHDOWN. C.Boswell extra point is GOOD, Center-C.Kuntz, "
        "Holder-C.Waitman.",
        RETURNED,
        CAUGHT,
    ),
    # 301107008, 2010; 320916021, 2012; 401772717, 2025: a fumbled snap is a carry for no yards, as in ESPN's box
    (
        "M.Stafford FUMBLES (Aborted) at DET 28, recovered by DET-J.Best at DET 28. J.Best to DET 28 for no gain "
        "(B.Thomas).",
        FUMBLE,
        SNAP,
    ),
    (
        "M.Vick FUMBLES (Aborted) at BLT 25, RECOVERED by BLT-A.McClellan at BLT 30. A.McClellan to BLT 30 for no gain "
        "(C.Harbor).",
        LOST,
        SNAP,
    ),
    (
        "(Shotgun) T.Scott reported in as eligible.  J.Daniels FUMBLES (Aborted) at CHI 45, RECOVERED by CHI-N.Wright "
        "at CHI 44.",
        LOST,
        SNAP,
    ),
    # 401772937, 2025: he picks up the bad snap and runs past the line (the net gain is in the ESPN grammar tests)
    (
        "(Shotgun) T.Tagovailoa FUMBLES (Aborted) at MIA 14, and recovers at MIA 14. T.Tagovailoa to MIA 22 for 8 yards "
        "(C.Lewis).",
        OWN,
        {"pass": False, "rush": True},
    ),
    # The center is charged with the fumble; the carry is still the man's who waited for the snap.
    # 290104016, 2008: the defense recovered
    (
        "(Shotgun) T.Jackson Aborted. M.Birk FUMBLES at 50, RECOVERED by PHI-J.Parker at MIN 47. J.Parker to MIN 47 for "
        "no gain (T.Jackson).",
        LOST,
        {**SNAP, "rusher_player_name": "T.Jackson"},
    ),
    # 401127989, 2019: the try written after the return touchdown is not this play's kick
    (
        "(14:53) (Shotgun) M.Rudolph Aborted. M.Pouncey FUMBLES at PIT 35, RECOVERED by LA-D.Fowler at PIT 26. D.Fowler "
        "for 26 yards, TOUCHDOWN.G.Zuerlein extra point is GOOD, Center-J.McQuaide, Holder-J.Hekker.",
        RETURNED,
        {**SNAP, "rusher_player_name": "M.Rudolph"},
    ),
    # 400791654, 2015: a punt followed, so nobody ran
    (
        "(9:22) B.Wing Aborted. T.Ott FUMBLES at NYG 45, recovered by NYG-B.Wing at NYG 45. B.Wing punts 42 yards to PHI "
        "2, downed by NYG-J.Hosley.",
        OWN,
        {"rush": False},
    ),
    # 401772929, 2025
    (
        "(Shotgun) B.Mayfield Aborted. G.Barton FUMBLES at TB 45, recovered by TB-B.Mayfield at TB 40.",
        OWN,
        {**SNAP, "rusher_player_name": "B.Mayfield"},
    ),
    # 401772634, 2025: a teammate ran on with it; the yards are not the passer's
    (
        "(Shotgun) J.Fields Aborted. J.Myers FUMBLES at NYJ 38, recovered by NYJ-B.Hall at NYJ 38. B.Hall to 50 for 12 "
        "yards (A.Singleton). ** Injury Update: NYJ-G.Wilson has returned to the game.",
        OWN,
        {**SNAP, "rusher_player_name": "J.Fields"},
    ),
    # 301118015, 2010: he picks it up and runs past the line (the net gain is in the ESPN grammar tests)
    (
        "(Shotgun) T.Thigpen Aborted. R.Incognito FUMBLES at MIA 30, recovered by MIA-T.Thigpen at MIA 30. T.Thigpen to "
        "MIA 40 for 10 yards (C.Tillman).",
        FUMBLE,
        {"pass": False, "rush": True, "rusher_player_name": "T.Thigpen"},
    ),
    # 401671750, 2024: a second fumble went out of the end zone for a safety, so nobody gained the row's 8 yards
    (
        "(Punt formation) J.Scott Aborted. J.Harris FUMBLES at LAC 7, recovered by LAC-J.Scott at LAC 0. J.Scott to LAC "
        "-5 for -5 yards (T.Hill). FUMBLES (T.Hill), ball out of bounds in End Zone, SAFETY.",
        ("20", "Safety"),
        {**SNAP, "rusher_player_name": "J.Scott"},
    ),
    # 400554321, 2014: a touchdown in the overturned ruling does not hide the pass in the one that stands
    (
        "(2:58) (Shotgun) J.Manziel FUMBLES (Aborted) at CLV 12, and recovers at CLV 8. J.Manziel to CLV 4 for -4 yards "
        "(K.Williams). FUMBLES (K.Williams), RECOVERED by BUF-N.Robey at CLV -8. TOUCHDOWN. The Replay Official "
        "challenged the incomplete pass ruling, and the play was REVERSED. (Shotgun) J.Manziel FUMBLES (Aborted) at CLV "
        "12, and recovers at CLV 8. J.Manziel pass incomplete short left (K.Williams).",
        OWN,
        {**THROWN_AWAY, "rush": False},
    ),
    # 281026015, 2008: the "no gain" is the return's, not the carrier's
    (
        "R.Williams up the middle to BUF 29 for 3 yards (P.Posluszny). FUMBLES (P.Posluszny), RECOVERED by BUF-K.Ellison "
        "at BUF 29. K.Ellison to BUF 29 for no gain (R.Williams).",
        LOST,
        {"pass": False, "rush": True, "yds_rushed": 3},
    ),
    # 401873051, 2026: the overturned ruling was the pass
    (
        "C.Wentz pass incomplete short right to J.Jefferson.Buffalo challenged the forward pass ruling, and the play was "
        "REVERSED.C.Wentz FUMBLES (Aborted) at MIN 43, RECOVERED by BUF-G.Rousseau at MIN 44.",
        LOST,
        {**SNAP, "completion": False},
    ),
    # 400820431, 2015: the loss before the throw is the passer's
    (
        "(13:02) (Shotgun) R.Wilson to MIN 44 for -5 yards. FUMBLES, and recovers at SEA 45. R.Wilson pass short middle to "
        "T.Lockett to MIN 4 for 35 yards (J.Robinson).",
        OWN,
        {**CAUGHT, "yds_receiving": 35},
    ),
    # 401671856, 2024: the ruling that stands starts after a space
    (
        "C.Stroud to IND 15 for -7 yards (D.Odeyingbo). FUMBLES (D.Odeyingbo), RECOVERED by IND-D.Odeyingbo at IND 18. "
        "D.Odeyingbo for 82 yards, TOUCHDOWN. The Replay Official reviewed the runner was not down by contact ruling, and "
        "the play was REVERSED. C.Stroud to IND 15 for -7 yards (D.Odeyingbo). FUMBLES (D.Odeyingbo), RECOVERED by "
        "IND-D.Odeyingbo at IND 18. D.Odeyingbo to IND 18 for no gain (J.Mixon).",
        LOST,
        {"pass": False, "rush": True, "rusher_player_name": "C.Stroud"},
    ),
    # 331124017, 2013: ESPN cut the text off inside the ruling that stands
    (
        "L.Blount left tackle to NE 44 for 9 yards (D.Ihenacho). FUMBLES (D.Ihenacho), RECOVERED by DEN-D.Trevathan at NE "
        "44. D.Trevathan pushed ob at NE 11 for 33 yards (L.Mankins). The Replay Assistant challenged the fumble ruling, "
        "and the play was REVERSED. L.Bl",
        LOST,
        {"pass": False, "rush": True, "rusher_player_name": "L.Blount", "yds_rushed": 9},
    ),
    # 401326582, 2021: he picked his fumble up and was intercepted
    (
        "(15:00) (Shotgun) T.Boyle to DET 20 for -5 yards. FUMBLES, and recovers at DET 19. T.Boyle pass intended for"
        " K.Hodge INTERCEPTED by D.Reed at DET 28. D.Reed pushed ob at DET 21 for 7 yards (K.Hodge).",
        OWN,
        {**PICKED, "rush": False},
    ),
    # 321209030, 2012: cut off too, and "Play Challenged by ... and REVERSED"
    (
        "M.Sanchez pass short left to J.Kerley to JAX 42 for 7 yards (D.Cox). FUMBLES (D.Cox), RECOVERED by JAX-D.Lowery "
        "at JAX 38. D.Lowery for 62 yards, TOUCHDOWN. Play Challenged by Replay Assistant and REVERSED. M.Sanchez pass "
        "short left to J.Kerley to JAX 42 f",
        LOST,
        {**CAUGHT, "yds_receiving": 7},
    ),
    # 281123014, 2008: the "no gain" is the return's, not the receiver's
    (
        "K.Orton pass short left to J.McKie to SL 7 for 6 yards (O.Atogwe). FUMBLES (O.Atogwe), RECOVERED by "
        "SL-F.Brown at SL 5. F.Brown to SL 5 for no gain (C.Steltz).",
        LOST,
        {**CAUGHT, "yds_receiving": 6},
    ),
    # 290913019, 2009: ESPN's plain "Fumble" can be a throw after the bad snap
    (
        "(Shotgun) J.Campbell FUMBLES (Aborted) at WAS 29, and recovers at WAS 28. J.Campbell pass short middle to"
        " L.Betts pushed ob at NYG 43 for 23 yards (M.Johnson).",
        FUMBLE,
        {**CAUGHT, "rush": False, "yds_receiving": 23},
    ),
    # 331013027, 2013: cut off after the formation
    (
        "(Shotgun) L.McCoy right end to PHI 39 for 12 yards (D.Revis). FUMBLES (D.Revis), RECOVERED by TB-D.Revis "
        "at PHI 39. D.Revis for 39 yards, TOUCHDOWN. The Replay Assistant challenged the runner was down by "
        "contact ruling, and the play was REVERSED. (Shotgun)",
        LOST,
        {"pass": False, "rush": True, "rusher_player_name": "L.McCoy", "yds_rushed": 12},
    ),
    # 290913029, 2009: "Play Challenged by PHI and REVERSED" took the fumble away
    (
        "L.McCoy right end to CAR 13 for 5 yards (R.Marshall). FUMBLES (R.Marshall), RECOVERED by CAR-R.Marshall "
        "at CAR 13. R.Marshall to CAR 13 for no gain (S.Andrews). Play Challenged by PHI and REVERSED. L.McCoy "
        "right end to CAR 12 for 6 yards (R.Marshall).",
        ("5", "Rush"),
        {"pass": False, "rush": True, "fumble_vec": False},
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
    ][::2]
    assert len(rows) >= len(PLAYS)
    for row, (text, (type_id, kind), _) in zip(rows, PLAYS):
        row["text"], row["type"] = text, {**row["type"], "id": type_id, "text": kind}
    proc = NFLPlayProcess(gameId=401772921)
    proc.espn_nfl_pbp(summary=summary)
    proc.run_processing_pipeline()
    return pl.DataFrame(proc.plays_json, infer_schema_length=None)


@pytest.mark.parametrize(("text", "kind", "want"), PLAYS, ids=[p[0][:42] for p in PLAYS])
def test_the_play_is_read_from_its_words(text, kind, want):
    row = _frame().filter(pl.col("text") == text)
    assert row.height == 1
    assert row.select(list(want)).to_dicts()[0] == want


def test_the_helper_columns_do_not_reach_the_output():
    assert not {"_ruling", "_catch"} & set(_frame().columns)
