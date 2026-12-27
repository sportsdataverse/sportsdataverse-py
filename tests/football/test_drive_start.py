"""Where an adapted drive starts, and how far it went, against ESPN's own drive for the same game.

Every pair is two real captures of one game: the provider's payload through its adapter, and ESPN's
summary. Drives are paired on their first scrimmage snap (period, yard line, distance, offense), so a
drive one feed splits differently from the other is left out rather than compared with a neighbor.
"""

from __future__ import annotations

import copy
import gzip
import json
from collections import Counter
from functools import lru_cache
from pathlib import Path

import pytest

from sportsdataverse.football.drive_start import _drive_start_yard_line, _is_kickoff as _reads_as_kickoff
from sportsdataverse.football.sources.contract import _validate_summary

TESTS = Path(__file__).resolve().parents[1]
NFL, CFB = TESTS / "nfl/fixtures", TESTS / "cfb/fixtures"


def _json(path: Path) -> dict:
    with (gzip.open if path.suffix == ".gz" else open)(path, "rt", encoding="utf-8") as fh:
        return json.load(fh)


@lru_cache(maxsize=None)
def _adapted(case: str) -> dict:
    if case == "nfl/yahoo":
        from tests.nfl.yahoo_pbp import test_to_espn_summary as t

        return t._yahoo_to_espn_summary(t._payload(t.CLE_JAX_YAHOO_ID), t.CLE_JAX_ROW)[0]
    if case == "nfl/cbs":
        from sportsdataverse.nfl.cbs_pbp.to_espn_summary import _cbs_nfl_to_espn_summary
        from tests.nfl.cbs_pbp import test_to_espn_summary as t

        return _cbs_nfl_to_espn_summary(*t._bodies(t._load()), t.CLE_JAX_ROW)[0]
    if case == "nfl/fox":
        from sportsdataverse.nfl.fox_pbp.to_espn_summary import _fox_nfl_to_espn_summary
        from tests.nfl.fox_pbp import test_fox_nfl_adapter as t

        meta = t._load("fox_nfl_401671775_meta.json")
        return _fox_nfl_to_espn_summary(t._load("fox_nfl_401671775.json"), meta.get("idmap_row") or meta)[0]
    if case == "nfl/shield":
        from tests.nfl.shield_pbp import test_to_espn_summary as t

        return t.shield_to_espn_summary(t._load("2026_01_CLE_JAX.json.gz"), t.CLE_JAX_ROW)[0]
    if case == "cfb/yahoo":
        from tests.cfb.yahoo_pbp import test_to_espn_summary as t

        return t._yahoo_to_espn_summary(t._load(f"{t.OSU_TEX_YAHOO_ID}.json.gz"), t.OSU_TEX_ROW)[0]
    if case == "cfb/cbs":
        from tests.cfb.cbs_pbp import test_to_espn_summary as t

        return t._adapt(t._load("cbs_cfb_401856682.json.gz"), t.OSU_TEX_ROW)[0]
    if case == "cfb/fox":
        from tests.cfb.fox_pbp import test_fox_cfb_adapter as t

        return t._fox_cfb_to_espn_summary(t._load("fox_cfb_401856679.json"), t.ROW)[0]
    from tests.cfb.ncaa_pbp import test_to_espn_summary as t

    return t.summary(case.split("/")[2])


#: case -> (ESPN summary, drives paired, of them opened by a kickoff, starts equal, yards equal), all observed.
#: The unequal starts are ESPN's own: a 0 on one Fox pair and one NCAA pair. The other unequal yards are a fumble return
#: ESPN counts in the drive, and two touchdown drives with a penalty that one feed counts and the other does not.
CASES = {
    "nfl/yahoo": (NFL / "summary_401872922.json", 18, 10, 18, 18),
    "nfl/cbs": (NFL / "summary_401872922.json", 18, 10, 18, 18),
    "nfl/shield": (NFL / "summary_401872922.json", 18, 10, 18, 18),
    "nfl/fox": (NFL / "espn_reference/summary_401671775.json.gz", 18, 6, 18, 18),
    "cfb/yahoo": (CFB / "summary_401856682.json", 16, 5, 16, 16),
    "cfb/cbs": (CFB / "summary_401856682.json", 16, 5, 16, 15),
    "cfb/fox": (CFB / "espn_reference/summary_401856679.json.gz", 18, 5, 17, 18),
    "cfb/ncaa/final_fcs_6386315": (CFB / "espn_reference/summary_401767513.json.gz", 18, 12, 17, 18),
    "cfb/ncaa/final_fbs_6386337": (CFB / "espn_reference/summary_401762505.json.gz", 15, 6, 15, 13),
}


def _drives(summary: dict) -> list[dict]:
    drives = summary["drives"]
    return [d for d in [*drives["previous"], drives.get("current")] if d and d.get("plays")]


def _is_kickoff(play: dict) -> bool:
    return "kickoff" in ((play.get("type") or {}).get("text") or "").lower()


def _snap(drive: dict) -> tuple | None:
    for play in drive["plays"]:
        start = play["start"]
        if (start.get("down") or 0) > 0 and not _is_kickoff(play):
            return play["period"]["number"], start.get("yardLine"), start.get("distance"), str(start["team"]["id"])
    return None


@pytest.mark.parametrize("case", CASES)
def test_drives_start_and_gain_what_espn_says(case):
    path, paired, after_kickoff, starts, yards = CASES[case]
    espn, ours = _drives(_json(path)), _drives(_adapted(case))
    seen = Counter(map(_snap, espn))
    reference = {_snap(d): d for d in espn if seen[_snap(d)] == 1}
    pairs = [(reference[_snap(d)], d) for d in ours if _snap(d) and _snap(d) in reference]
    observed = (
        len(pairs),
        sum(_is_kickoff(d["plays"][0]) for _, d in pairs),
        sum(e["start"].get("yardLine") == d["start"]["yardLine"] for e, d in pairs),
        sum(e.get("yards") == d["yards"] for e, d in pairs),
    )
    assert observed == (paired, after_kickoff, starts, yards)


@pytest.mark.parametrize("case", CASES)
def test_the_contract_rejects_a_drive_started_at_the_tee(case):
    """The same real summary with every drive started at its first play's own spot must not be served."""
    league, source = case.split("/")[:2]
    summary = copy.deepcopy(_adapted(case))
    assert _validate_summary(summary, league, source).ok

    for drive in _drives(summary):
        drive["start"]["yardLine"] = drive["plays"][0]["start"]["yardLine"]
    assert any("a kickoff opens" in m for m in _validate_summary(summary, league, source).invalid)
    # ESPN's own feed is never judged on it
    assert not any("a kickoff opens" in m for m in _validate_summary(summary, league, "espn").invalid)


@pytest.mark.parametrize(
    ("name", "ends", "start"),
    [
        ("summary_401644749.json", (80, 38), 38),  # re-teed after a penalty on the first kick
        ("review_laterals/summary_401856666_trimmed.json.gz", (0, 10), 10),  # a timeout between the two rows
        ("summary_401752844.json", (0, 25), 25),  # a return touchdown, then the next kickoff
    ],
)
def test_the_last_of_several_opening_kickoffs_counts(name, ends, start):
    """ESPN lists more than one kickoff on a drive, and starts the drive where the last one ended."""
    drives = _drives(_json(CFB / name))
    drive = next(d for d in drives if tuple(p["end"].get("yardLine") for p in d["plays"][:3] if _is_kickoff(p)) == ends)
    assert drive["start"]["yardLine"] == _drive_start_yard_line(drive["plays"]) == start


def test_a_drive_without_plays_has_no_start():
    assert _drive_start_yard_line([]) is None


def _drive_opened_by(summary: dict, text: str) -> tuple[dict, dict]:
    """The drive holding the kickoff whose text has ``text``, and that row."""
    return next((d, p) for d in _drives(summary) for p in d["plays"] if text in (p.get("text") or ""))


def test_a_kickoff_the_kicking_team_recovers_starts_its_drive_at_the_recovery():
    """YSU @ NDSU: Youngstown State fumbled the return, and the page prints the drive under its name.

    ESPN's drive is North Dakota State's: 91, 9 yards, a touchdown.
    """
    drive, kickoff = _drive_opened_by(_adapted("cfb/ncaa/final_fcs_6386315"), "recovered by NDSU Huber,Kegan")
    assert drive["team"]["displayName"] == "North Dakota St."
    assert (drive["start"]["yardLine"], drive["yards"]) == (91, 9)
    assert (kickoff["start"]["team"]["id"], kickoff["start"]["yardLine"]) == ("2449", 35)
    assert (kickoff["end"]["team"]["id"], kickoff["end"]["yardLine"]) == ("2449", 91)


def test_a_retaken_kickoff_typed_by_its_fumble_is_still_a_kickoff():
    """JAX @ CLE 2024: a fumbled kick wiped out by a flag, a timeout, then the kick again to a touchback."""
    from tests.nfl.fox_pbp import test_fox_nfl_adapter as t

    summary, _ = t._adapted("fox_nfl_401671635.json", "401671635", "30", "5")
    drive, retaken = _drive_opened_by(summary, "D.Hopkins kicks 70 yards from CLE 30 to end zone, Touchback.")
    assert [p["type"]["text"] for p in drive["plays"][:3]] == [
        "Fumble Recovery (Opponent)",
        "Official Timeout",
        "Kickoff",
    ]
    assert drive["start"]["yardLine"] == retaken["end"]["yardLine"] == 30


def test_a_live_cbs_kickoff_starts_the_drive_where_cbs_says():
    """Every kickoff of a real game as the feed's last row, before the snap that would state its end."""
    from sportsdataverse.nfl.cbs_pbp.to_espn_summary import _cbs_nfl_to_espn_summary
    from tests.nfl.cbs_pbp import test_to_espn_summary as t

    plays, stated, scoreboard = t._bodies(t._load())
    plays = sorted(plays, key=lambda p: int(p["id"]))
    final = {p["id"]: p["end"] for d in _drives(_adapted("nfl/cbs")) for p in d["plays"]}
    seen = 0
    for i in range(1, len(plays) + 1):
        if not any("kickoff" in sub for sub in _subplays(plays[i - 1])):
            continue
        drive = _drives(_cbs_nfl_to_espn_summary(plays[:i], stated, scoreboard, t.CLE_JAX_ROW)[0])[-1]
        kickoff = next(p for p in reversed(drive["plays"]) if _is_kickoff(p))
        assert drive["start"]["yardLine"] == kickoff["end"]["yardLine"] == final[kickoff["id"]]["yardLine"]
        assert kickoff["end"]["team"] == final[kickoff["id"]]["team"]
        # with no stated start the ball stays at the tee: the return yardage says nothing about the kicking club
        unstated = [{**d, "starting_yardline": None} for d in stated]
        drive = _drives(_cbs_nfl_to_espn_summary(plays[:i], unstated, scoreboard, t.CLE_JAX_ROW)[0])[-1]
        kickoff = next(p for p in reversed(drive["plays"]) if _is_kickoff(p))
        assert kickoff["end"]["yardLine"] == kickoff["start"]["yardLine"]
        seen += 1
    assert seen == 10


def _subplays(play: dict) -> list[dict]:
    subplays = (play.get("subplays") or {}).get("subplay") or []
    return subplays if isinstance(subplays, list) else [subplays]


@pytest.mark.parametrize(
    ("down", "text", "kickoff"),
    [
        (0, "D.Hopkins kicks yards from CLE 35 to the JAX End Zone. T.Bigsby FUMBLES (O.Okoronkwo)", True),
        (0, "Tyler Robles kickoff for 65 yds for a touchback", True),
        (1, "Jadarian Price run for 1 yd for a TD (Tyler Robles Kick)", False),
        (0, "TV Timeout", False),
    ],
)
def test_a_kickoff_is_told_by_its_text_when_its_type_names_the_result(down, text, kickoff):
    assert _reads_as_kickoff({"type": {"text": "Fumble"}, "start": {"down": down}, "text": text}) is kickoff
