"""A run or catch ESPN types "Penalty", for the foul enforced after it, is a scrimmage play (NM-0469).

Through 2024 ESPN typed these snaps "Rush" and "Pass Reception"; the 2025+ vendor feed types them "Penalty". The row
stayed out of the team's plays, the passer's attempts and tackles for loss, and ESPN's own numbers on it are wrong
twice: ``statYardage`` adds the foul to the gain whichever way it went, and the end spot is the start plus the foul
without the gain. ESPN's box score has the attempts and the next snap has the spot.

Fixtures are the committed ESPN summaries of the games in :data:`SNAPS`; ``fixtures/penalty_typed/`` holds the three
that no other test had.
"""

from __future__ import annotations

import functools
import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb._yardage import ball_yards
from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from sportsdataverse.validation.box_reconcile import evaluate_box

pytestmark = pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning")

FIX = Path(__file__).parent / "fixtures"
#: play id -> (fixture, start and end yards to the end zone, the ball's yards, tackle for loss).
#: The end is the next snap's spot; the comment has ESPN's own end.
SNAPS = {
    401754598323: ("summary_401754598.json", 78, 85, 3, False),  # 88
    401762858478: ("summary_401762858.json", 14, 23, 1, False),  # 24
    401858439370: ("summary_401858439.json", 6, 14, 2, False),  # 16
    401856635255: ("turnover_spots/401856635.json.gz", 25, 19, 16, False),  # 0, read as the 99: EPA -3.97
    401856635383: ("turnover_spots/401856635.json.gz", 84, 92, 0, False),  # 92
    401856785216: ("supp002/401856785_trimmed.json.gz", 53, 63, 7, False),  # 63
    401856785243: ("supp002/401856785_trimmed.json.gz", 58, 67, 1, False),  # 68
    401856785872: ("supp002/401856785_trimmed.json.gz", 72, 82, 3, False),  # 0
    401754372608: ("ot_timeouts/summary_401754372_trimmed.json.gz", 80, 75, -10, True),  # 0
    401761667501: ("refiled/summary_401761667_trimmed.json.gz", 55, 63, 2, False),  # 65
    # one foul declined, one enforced: "declined" kept the end at the start
    401856705253: ("penalty_typed/401856705_trimmed.json.gz", 46, 60, 1, False),  # 61
    # a false start after the catch
    401864544158: ("penalty_typed/401864544_trimmed.json.gz", 39, 33, 11, False),  # 44
    # the next row is a stray one with no spot (0 yards to go), so ESPN's end stays; it was read as the 99
    401856685253: ("penalty_typed/401856685_trimmed.json.gz", 77, 82, 19, False),  # 82
    401861968688: ("nm0293/summary_401861968_trimmed.json.gz", 44, 48, 6, False),  # 54
}
#: (fixture, team) -> ESPN's pass attempts, each one short before this change
ATTEMPTS = {
    ("turnover_spots/401856635.json.gz", 2453): 24,
    ("supp002/401856785_trimmed.json.gz", 38): 35,
    ("ot_timeouts/summary_401754372_trimmed.json.gz", 25): 40,
    ("refiled/summary_401761667_trimmed.json.gz", 326): 26,
    ("nm0293/summary_401861968_trimmed.json.gz", 295): 45,
}

#: (fixture, team) -> first downs created (rushing, passing, penalty), which add up to ESPN's total. The foul gave the
#: first down on a pass (one too many passing before) and on a run (one too many rushing).
FIRST_DOWNS = {
    ("penalty_typed/401864544_trimmed.json.gz", 23): (4, 11, 1),
    ("enforced_spots/401860889.json.gz", 249): (5, 26, 3),
}

#: "Penalty" rows whose text says NO PLAY in those games
WIPED = 100


@functools.cache
def _process(name: str) -> tuple[dict, pl.DataFrame, dict]:
    raw = (FIX / name).read_bytes()
    summary = json.loads(gzip.decompress(raw) if name.endswith(".gz") else raw)
    proc = CFBPlayProcess(gameId=int(summary["header"]["id"]), join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    box = proc.run_processing_pipeline()["advBoxScore"]
    return summary, proc.plays_frame, box


def _team(box: dict, tid: int) -> dict:
    return next(r for r in box["team"] if int(r["pos_team"]) == tid)


@pytest.mark.parametrize("play_id", SNAPS)
def test_the_snap_is_a_play_with_its_own_yards_and_the_next_snaps_spot(play_id):
    name, start, end, yards, tfl = SNAPS[play_id]
    row = _process(name)[1].with_columns(ball=ball_yards()).filter(pl.col("id").cast(pl.Int64) == play_id)
    assert row["type.text"].to_list() == ["Penalty"]
    got = row.select("play", "scrimmage_play", "TFL", "ball", "start.yardsToEndzone", "end.yardsToEndzone").row(0)
    assert got == (True, True, tfl, yards, start, end)
    assert row["statYardage"].item() == start - end
    assert row["EPA"].item() == pytest.approx(row["EP_end"].item() - row["EP_start"].item(), abs=1e-4)


@pytest.mark.parametrize(("name", "tid"), ATTEMPTS)
def test_pass_attempts_match_espns_box(name, tid):
    summary, plays, box = _process(name)
    espn = next(t for t in summary["boxscore"]["teams"] if int(t["team"]["id"]) == tid)
    stated = {s["name"]: s["displayValue"] for s in espn["statistics"]}["completionAttempts"]
    assert int(stated.replace("/", "-").split("-")[1]) == ATTEMPTS[name, tid]
    passers = sum(r["Att"] or 0 for r in box["pass"] if int(r["pos_team"]) == tid)
    assert passers == ATTEMPTS[name, tid]


@pytest.mark.parametrize(("name", "tid"), FIRST_DOWNS)
def test_a_first_down_the_foul_gave_counts_once(name, tid):
    summary, _plays, box = _process(name)
    espn = next(t for t in summary["boxscore"]["teams"] if int(t["team"]["id"]) == tid)
    team = _team(box, tid)
    got = tuple(team[f"{kind}_first_downs_created"] for kind in ("rushing", "passing", "penalty"))
    assert got == FIRST_DOWNS[name, tid]
    assert sum(got) == int({s["name"]: s["displayValue"] for s in espn["statistics"]}["firstDowns"])


@pytest.mark.parametrize("name", sorted({v[0] for v in SNAPS.values()} | {n for n, _ in FIRST_DOWNS}))
def test_the_box_reconciles_with_the_plays(name):
    """The per-game check (``validate=True``) restates the box's own rules, so it has to know this one too."""
    _summary, plays, box = _process(name)
    totals = next(r for r in evaluate_box(plays, box, "cfb") if r.rule == "box.team_totals_match_plays")
    assert totals.n_checked > 100
    assert totals.n_violations == 0, totals.samples


@pytest.mark.parametrize("name", sorted({v[0] for v in SNAPS.values()}))
def test_drive_scripting_yards_are_the_balls(name):
    """Its yards leave out the foul after the play, as the team totals do."""
    _summary, plays, box = _process(name)
    stood = plays.filter((pl.col("scrimmage_play") == True) & (pl.col("penalty_no_play") == False))  # noqa: E712
    for tid in {int(r["pos_team"]) for r in box["drive_scripting"]}:
        yards = sum(r["yards"] for r in box["drive_scripting"] if int(r["pos_team"]) == tid)
        assert yards == stood.filter(pl.col("pos_team") == tid).select(ball_yards().sum()).item(), tid


@pytest.mark.parametrize("name", sorted({v[0] for v in SNAPS.values()}))
def test_passes_and_rushes_add_up_to_the_scrimmage_plays(name):
    """No run or pass sits outside the plays the per-play rates divide by."""
    _summary, plays, box = _process(name)
    for team in box["team"]:
        own = plays.filter(pl.col("pos_team") == int(team["pos_team"]))
        snaps = own.filter((pl.col("rush") == True) | (pl.col("pass") == True))  # noqa: E712
        typed = snaps.filter(pl.col("type.text") == "Penalty")
        assert typed["scrimmage_play"].all()
        assert team["passes"] + team["rushes"] == team["scrimmage_plays"]
        assert team["scrimmage_plays"] == own.filter(pl.col("scrimmage_play") == True).height  # noqa: E712


def test_a_penalty_that_wiped_the_snap_is_still_no_play():
    """Picked by the text, not by the flags, so a wiped snap read as a run or a pass fails here."""
    wiped = 0
    for name in sorted({v[0] for v in SNAPS.values()}):
        plays = _process(name)[1]
        rows = plays.filter((pl.col("type.text") == "Penalty") & pl.col("text").str.contains("NO PLAY"))
        wiped += rows.height
        for flag in ("rush", "pass", "play", "scrimmage_play"):
            assert not rows[flag].any(), (name, flag)
    assert wiped == WIPED
