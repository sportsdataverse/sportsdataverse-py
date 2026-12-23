"""Plays ESPN types by the fumble that followed: the throw, the pick or the fumbled snap has to come from the words.

Each row is a real play's text and ESPN's own type for it, from 2008 to 2025, written over plain runs of one stored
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
    # 401772937, 2025: he picks up the bad snap and runs past the line; ESPN's box keeps the net gain (3 on this row)
    (
        "(Shotgun) T.Tagovailoa FUMBLES (Aborted) at MIA 14, and recovers at MIA 14. T.Tagovailoa to MIA 22 for 8 yards "
        "(C.Lewis).",
        OWN,
        {"pass": False, "rush": True, "yds_rushed": 3},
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
