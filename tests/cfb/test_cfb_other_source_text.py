"""How Yahoo, CBS and Fox word a play, read by the parser every source goes through.

Each row is a real play's text and the type its adapter gives it, from the first and the last season that source
words the form that way (Yahoo 2016-26, CBS 2018-26, Fox 2017-26). They are written over plain runs of one stored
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
from sportsdataverse.football.fox_common import _classify

pytestmark = pytest.mark.filterwarnings(
    r"ignore:CFB game \d+. no pregame (spread|total) is available:sportsdataverse.errors.DefaultOddsWarning"
)
GAME = Path(__file__).parent / "fixtures" / "play_text_forms" / "summary_401628424_trimmed.json.gz"

RUN_TD, PASS_TD, PUNT, CATCH = "Rushing Touchdown", "Passing Touchdown", "Punt", "Pass Reception"
OWN, LOST = "Fumble Recovery (Own)", "Fumble Recovery (Opponent)"
TYPE_IDS = {RUN_TD: "68", PASS_TD: "67", PUNT: "52", CATCH: "24", OWN: "9", LOST: "29", "Sack": "7"}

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
    for row, (text, kind, _) in zip(rows, PLAYS):
        row["text"], row["type"] = text, {**row["type"], "id": TYPE_IDS[kind], "text": kind}
    proc = CFBPlayProcess(gameId=401628424, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame


@pytest.mark.parametrize(("text", "kind", "want"), PLAYS, ids=[p[0][:45] for p in PLAYS])
def test_the_words_are_read(text, kind, want):
    row = _frame().filter(pl.col("text") == text)
    assert row.height == 1
    assert row.select(list(want)).to_dicts()[0] == want


def test_a_cbs_sack_coded_incomplete_is_a_sack():
    sack = "J.Salopek steps back to pass. J.Salopek sacked at WMC 18 for -5 yards (A.Brule)"
    assert _espn_type_id(["IncompletePass"], None, False, sack) == "7"
    assert _espn_type_id(["IncompletePass"], None, False, "K.Hansen incomplete. Intended for V.Jefferson.") == "3"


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
    ],
)
def test_fox_types_what_the_words_say(text, code, want):
    assert _classify({"playDescription": text}, [{"text": code}], "home", {}, 1)[0] == want
