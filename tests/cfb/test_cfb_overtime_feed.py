"""College overtime as ESPN files it: no game clock, one possession per team per period from the 25.

Captures in ``fixtures/overtime_feed/`` (its README gives their provenance) are ESPN's summaries trimmed to
``boxscore``, ``drives``, ``gameInfo``, ``header``, ``pickcenter`` and ``scoringPlays``:

* 401641021, Kennesaw State @ UTEP 2024, two overtimes. ESPN files both second-overtime drives under
  period 5, all but UTEP's touchdown.
* 400869820, Louisiana @ New Mexico State 2016, two overtimes. Every overtime row but New Mexico State's
  winning touchdown (which only the scoring summary has) is period 5, and Louisiana's own fumble
  recovered for the tying touchdown is typed "Fumble Return Touchdown" with New Mexico State as the start
  team. ESPN's core API names Darius Hoggins (Louisiana) as the rusher and scorer.
* 401282717, Illinois @ Penn State 2021, nine overtimes. Both second-overtime drives are also filed under
  period 5, as stale copies.
* 401426542, Houston @ UTSA 2022, three overtimes. Houston's winning try has no start team in the feed.
* 400787460, Troy @ Appalachian State 2015, three overtimes, every overtime row period 5. Appalachian State's
  second-overtime possession opens with a holding flag (1st and 20 from the 35).
* 263630135, Texas Tech @ Minnesota 2006 (Insight Bowl), one overtime. ESPN files Minnesota's first snap
  twice, "1st and 0" and "1st and 10" at the 25.
* 262430066, Toledo @ Iowa State 2006, three overtimes. ESPN files Toledo's first-overtime PAT after Iowa
  State's snaps, and Iowa State's third-overtime possession is one play, a 25-yard touchdown with its try.
* 323152633, Missouri @ Tennessee 2012, four overtimes. ESPN files a copy of Tennessee's first-overtime opening
  snap (and one of a Missouri snap) among the second overtime's rows.
* 293250087, Connecticut @ Notre Dame 2009, two overtimes, its overtime plays filed twice and out of order.
* 312742426, Air Force @ Navy 2011, one overtime. A flag sits between Navy's touchdown and its PAT, and ESPN
  numbers Air Force's PAT before the snap ahead of its touchdown.
* 272860096, LSU @ Kentucky 2007, three overtimes under one "Final/OT" linescore, every overtime row period
  5. Kentucky's first possession opens with two flags, so its first row that reads as an opening is LSU's.
* 252600228, Miami @ Clemson 2005, three overtimes ("Final/3OT"), every overtime row period 5. ESPN spots
  Miami's first snap at the 75 (the 25 from the wrong end) and Clemson's at the 35.

The other games are the whole-game captures at the fixtures root. Every game runs with one injected
line (a pick'em, so the tie value is 0.5).
"""

from __future__ import annotations

import functools
import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import (
    CFBPlayProcess,
    _anchored_possession,
    _drop_overtime_refilings,
    _linescore_overtimes,
    _lone_ot_touchdown,
    _ot_possession_periods,
    _ot_try_team,
    _OvertimeRows,
    _shootout_slot_periods,
)
from sportsdataverse.cfb.cfb_wp_overtime import ot_first_team
from sportsdataverse.football.fixed_drives import add_fixed_drives_series

# The injected line is no market's, so processing warns DefaultOddsWarning incidentally;
# tests/cfb/test_cfb_pbp_offline.py::test_default_odds_warn asserts it. Captures whose period steps back
# warn PlayOrderWarning; test_cfb_whole_game_oracle.py::test_period_monotonic_or_the_step_back_warns asserts it.
pytestmark = [
    pytest.mark.filterwarnings(
        r"ignore:CFB game \d+. no pregame spread is available:sportsdataverse.errors.DefaultOddsWarning"
    ),
    pytest.mark.filterwarnings(r"ignore:CFB game \d+. the period steps back:sportsdataverse.errors.PlayOrderWarning"),
]

FIX = Path(__file__).parent / "fixtures"
ODDS = {"gameSpread": 0.0, "overUnder": 55.5, "homeFavorite": True, "gameSpreadAvailable": False}


def _summary(game_id: int) -> dict:
    for path in (FIX / "overtime_feed" / f"{game_id}_trimmed.json.gz", FIX / f"summary_{game_id}_trimmed.json.gz"):
        if path.exists():
            with gzip.open(path, "rt", encoding="utf-8") as fh:
                return json.load(fh)
    return json.loads((FIX / f"summary_{game_id}.json").read_text(encoding="utf-8"))


@functools.cache
def _run(game_id: int) -> tuple[CFBPlayProcess, dict]:
    proc = CFBPlayProcess(gameId=game_id, join_participants=False, odds_override=ODDS)
    proc.espn_cfb_pbp(summary=_summary(game_id))
    return proc, proc.run_processing_pipeline()


def _plays(game_id: int) -> pl.DataFrame:
    return _run(game_id)[0].plays_frame.sort("game_play_number")


@pytest.mark.parametrize(
    ("game", "timeouts", "raw_team", "first_id", "drive", "offense", "tied"),
    [
        (401426590, [401426590105000011], 2348, 401426590105282351, 40142659028, 242, 35),
        (401634106, [401634106105000009], 2692, 401634106105272694, 40163410625, 16, 41),
        (
            401677087,
            [401677087105000011, 401677087105000012, 401677087105000013],
            23,
            401677087105272401,
            40167708727,
            58,
            27,
        ),
        # Controls: later timeout in OT2 and no timeout at all.
        (401641021, [], None, 401641021105342583, 40164102131, 338, 28),
        (401426542, [], None, 401426542105000000, 40142654224, 248, 24),
    ],
)
def test_first_overtime_offense_ignores_misfiled_timeouts(game, timeouts, raw_team, first_id, drive, offense, tied):
    """#633: a timeout filed ahead of the drives is not the first snap.

    In 401634106 the touchdown summaries precede the rest of the series.
    The scoring ledger independently places Sacramento State's touchdown first.
    """
    summary = _summary(game)
    provider = {
        int(play["id"]): (int(series["id"]), play)
        for series in summary["drives"]["previous"]
        for play in series.get("plays", [])
    }
    for event in timeouts:
        series, timeout = provider[event]
        assert series != drive and timeout["type"]["text"] == "Timeout"
        assert int(timeout["start"]["team"]["id"]) == raw_team != offense
    series, snap = provider[first_id]
    assert series == drive and int(snap["start"]["team"]["id"]) == offense
    if game == 401634106:
        opening = next(score for score in summary["scoringPlays"] if score["period"]["number"] == 5)
        assert int(opening["id"]) == first_id
    ot = _plays(game).filter(pl.col("period") == 5)
    start = ot.head(len(timeouts) + 1)
    assert start["id"].to_list() == [*timeouts, first_id]
    assert start["type.text"].to_list() == ["Timeout"] * len(timeouts) + [snap["type"]["text"]]
    assert int(start["drive.id"][-1]) == drive
    assert start["clock.displayValue"][-1] == snap["clock"]["displayValue"] == "0:00"
    assert start["start.homeScore"][-1] == start["start.awayScore"][-1] == tied
    assert start["start.pos_team.id"].to_list() == [offense] * start.height
    assert ot.select(ot_first_team(ot.columns)).to_series().unique().to_list() == [offense]


def test_single_captured_touchdown_belongs_to_the_second_overtime():
    # Missouri at Auburn. Neither side scored in OT1. The only captured OT
    # snap is Missouri's six points in OT2. Keep its original play label.
    plays = _plays(401752740)
    overtime = plays.filter(pl.col("period.number") >= 5)
    assert overtime.select(
        "id",
        "period.number",
        "period",
        "start.pos_team.id",
        "start.homeScore",
        "start.awayScore",
        "homeScore",
        "awayScore",
    ).rows() == [(401752740105000002, 5, 6, 142, 17, 17, 17, 23)]
    # Neither the header nor an OT2 drive alone is sufficient evidence.
    assert _lone_ot_touchdown(plays, None) is None
    incomplete = _summary(401752740)["header"]
    incomplete["competitions"][0]["competitors"][0]["linescores"][5] = None
    assert _lone_ot_touchdown(plays, incomplete) is None
    assert _lone_ot_touchdown(plays.drop("drive.start.period.number"), _summary(401752740)["header"]) is None


def _rows(game_id: int, tails: list[str]) -> pl.DataFrame:
    """The overtime rows whose play id ends in one of ``tails``, in play order."""
    plays = _plays(game_id).filter(pl.col("period.number") >= 5)
    return plays.filter(pl.col("id").cast(pl.Utf8).str.slice(-len(tails[0])).is_in(tails))


def _r(first: int, last: int) -> list[str]:
    return [f"{i:04d}" for i in range(first, last + 1)]


#: Kennesaw State's second-overtime possession (two timeouts included)
_KSU_OT2 = ["2471", "2482", "2493", "2514", "0018", "2525", "2536", "2547", "2568", "0019", "2579"]

#: The overtime of each overtime row (last four digits of its id), read off the possession order and
#: checked against the scoring summary and the linescores. A row not listed is in the period ESPN labels it.
_OVERTIME = {
    # OT1 Kennesaw State TD, UTEP TD; OT2 UTEP TD (two-point try), Kennesaw State out on downs
    401641021: {6: ["2401", "2412", "2423", "2434", "2445", *_KSU_OT2]},
    # OT1 New Mexico State TD, Louisiana TD; OT2 Louisiana missed FG, New Mexico State (winning TD not in the feed)
    400869820: {5: ["0285"], 6: [*_r(290, 296), *_r(299, 304)]},
    # OT1 Texas State FG, Ohio FG; OT2 Ohio TD, Texas State TD; OT3 Texas State TD and try, Ohio TD and try.
    # ESPN files the four touchdowns last; every other row is period 5.
    400869264: {
        6: ["0294", "0295", "0297", "0298", "0299", "0300", "0303", "0305", "0306", "0307", "0308"],
        7: ["0311", "0312", "0315", "0316", "0317"],
    },
    # 2019, every overtime row period 5. OT1 Baylor TD, TCU TD; OT2 TCU TD, Baylor TD; OT3 Baylor TD (try
    # failed), TCU intercepted
    401112081: {
        6: [*_r(224, 228), *_r(232, 236)],
        7: ["0240", "0241", *_r(245, 247), *_r(249, 250), *_r(252, 258)],
    },
    # 2007, every overtime row period 5. OT1 Nevada TD, Boise State TD; OT2 Boise State TD, Nevada TD; OT3 Nevada
    # FG, Boise State FG; OT4 Boise State TD and try, Nevada TD (try failed). ESPN files a Boise State snap of
    # the fourth (8249) among Nevada's, and Nevada's try (8260) before its touchdown.
    272870068: {6: _r(8230, 8234), 7: _r(8235, 8246), 8: [*_r(8247, 8249), *_r(8251, 8254), *_r(8256, 8260)]},
    # 2015, every overtime row period 5. OT1 Troy TD, Appalachian State TD; OT2 Appalachian State FG (its first row
    # the holding flag 0255), Troy FG; OT3 Troy out on downs, Appalachian State FG
    400787460: {6: ["0255", *_r(256, 259), *_r(262, 266)], 7: [*_r(269, 275), *_r(279, 284)]},
    # 2006. OT1 Iowa State TD, Toledo TD (its PAT 6191 filed late, after Iowa State's rows); OT2 Toledo TD, Iowa
    # State TD; OT3 Iowa State TD on its first snap and try, Toledo TD and failed try
    262430066: {6: _r(6192, 6199), 7: ["6200", "6201", "6202", "6203", "6205", "6207", "6208", "6209", "6210"]},
    # 2012. OT1 Missouri TD, Tennessee TD; OT2 Tennessee TD, Missouri TD; OT3 Missouri TD (try failed), Tennessee
    # TD (try failed); OT4 Tennessee out on downs, Missouri FG. 3228 and 3218 are ESPN's copies of earlier snaps,
    # left where ESPN files them.
    323152633: {
        6: ["3221", "3222", "3223", "3224", "3226", "3228", "3218", "3229", "3235", "3236", "3237", "3238"],
        7: _r(3239, 3251),
        8: ["3253", "3254", "3255", "3256", "3257", "3258", "3260", "3261", "3262"],
    },
    # 2007, every overtime row period 5, one "Final/OT" linescore. OT1 Kentucky TD (opened by two flags), LSU TD;
    # OT2 LSU FG, Kentucky FG; OT3 Kentucky TD (try failed), LSU out on downs. Kentucky's first snap is a flag,
    # so LSU's 1st and 10 at the 25 is the first row that reads as an opening; it is not the first possession.
    272860096: {
        6: ["6250", "6251", "6252", "6254", "6255", "6259", "6260", "6261", "6262", "6263"],
        7: _r(6264, 6280),
    },
    # 2005, every overtime row period 5, "Final/3OT". OT1 Miami TD (its first snap filed at the 75, from the wrong
    # end), Clemson TD (its first snap at the 35); OT2 Clemson FG, Miami FG; OT3 Miami TD (try failed), Clemson
    # intercepted
    252600228: {6: ["8221", *_r(8223, 8227), *_r(8230, 8234)], 7: _r(8235, 8239)},
    # 2021: the second overtime's rows are filed as period 5, the shootout's numbered. A snap filed ahead of the
    # first possession's opening (1st and 10 at the 12) does not open it.
    401282146: {6: ["0238", "0239", "0240", "0243", "0244", "0245", "0246"]},
    # 2024, eight overtimes, the shootout from the third. ESPN numbers the fifth overtime's two made attempts
    # (period 9, filed after the seventh) and the eighth's; the misses of the sixth to eighth take the slots
    # left, the timeouts and the flag go with their team's attempt.
    401628439: {
        6: ["0224", "0225", "0227"],
        7: ["0235", "0237", "0238"],
        8: ["0242", "0244"],
        10: ["0254", "0255", "0257"],
        11: ["0261", "0263", "0264", "0265"],
        12: ["0269"],
    },
    # 2024: two San José State third-overtime tries a flag undid, filed among the second overtime's rows
    401677087: {
        6: ["2621", "2632", "2643", "2654", "2665", "2686", "2711", "2722", "2733"],
        7: ["2809", "2811"],
    },
}


@pytest.mark.parametrize("game_id", list(_OVERTIME))
def test_overtime_rows_take_the_period_of_their_possession(game_id):
    truth = {tail: period for period, tails in _OVERTIME[game_id].items() for tail in tails}
    ot = _plays(game_id).filter(pl.col("period.number") >= 5)
    tails = ot["id"].cast(pl.Utf8).str.slice(-4)
    assert set(truth) <= set(tails)
    labels = dict(zip(tails, ot["period.number"], strict=True))
    assert dict(zip(tails, ot["period"], strict=True)) == labels | truth


@pytest.mark.parametrize("game_id", [401282717, 401524025, 243040130, 401677180, 401866418])
def test_a_feed_that_numbers_its_overtimes_keeps_its_labels(game_id):
    ot = _plays(game_id).filter(pl.col("period.number") >= 5)
    assert ot.height > 0 and (ot["period"] == ot["period.number"]).all()


def test_a_second_overtime_filed_as_the_first_is_valued_as_the_second():
    """Kennesaw State's second-overtime possession, 8 down after UTEP's touchdown and try. Read as the
    first overtime, it was the second team level with the first team's score on the board, a state
    the rules can't produce: flat at the tie value (0.5) and the whole swing, -0.5, on the last snap."""
    ot = _plays(401641021).filter(pl.col("period.number") >= 5)
    for suffix in ("", "_naive"):
        assert ot["home_wp_after" + suffix][:-1].to_list() == pytest.approx(ot["home_wp_before" + suffix][1:].to_list())
        assert ot["home_wp_after" + suffix][-1] == 1
    ksu = _rows(401641021, _KSU_OT2).filter(pl.col("type.text") != "Timeout")
    assert ksu["period.number"].to_list() == [5] * 9
    assert ksu["period"].to_list() == [6] * 9
    assert (ksu["start.pos_team.id"] == 338).all() and (ksu["pos_score_diff_start"] == -8).all()
    assert (ksu["wp_before"] < 0.2).all()
    last = ksu.row(-1, named=True)
    assert (last["start.down"], last["start.distance"], last["type.text"]) == (4, 9, "Pass Incompletion")
    assert -0.1 < last["wpa"] < 0
    assert 0 < last["go_wp"] < 0.1 and last["fourth_down_recommendation"] == "go"


def test_an_own_fumble_recovered_for_a_touchdown_is_the_offenses():
    """400869820105000285: "Darius Hoggins 0 Yd Fumble Return (Stevie Artigue Kick)" tied the game 31-31
    for Louisiana (309), which had the ball on the snap before it (2nd and 6 at the 10). It read as
    New Mexico State's lost fumble and defensive touchdown: EPA -12.06."""
    (td,) = _rows(400869820, ["0285"]).iter_rows(named=True)
    assert td["pos_team"] == 309 and td["type.text"] == "Fumble Recovery (Own) Touchdown"
    assert td["offense_score_play"] and not td["defense_score_play"]
    assert not td["fumble_lost"] and not td["turnover_vec"]
    assert 0 < td["EPA"] < 4 and td["wpa"] > 0
    team = _run(400869820)[1]["advBoxScore"]["team"]
    team = team if isinstance(team, pl.DataFrame) else pl.DataFrame(team)
    nmsu = team.filter(pl.col("pos_team") == 166).row(0, named=True)
    assert nmsu["EPA_overall_off"] > -5  # -15.74 with Louisiana's touchdown charged to its offense


def test_a_possession_that_ends_in_a_touchdown_ends_its_fixed_drive():
    """400869820: ESPN files New Mexico State's first-overtime possession, Louisiana's tying one and
    Louisiana's second-overtime field goal try in one drive. Louisiana goes second in the first overtime
    and first in the second, so its touchdown and its next snap share a team, and its two possessions
    read as one fixed drive."""
    plays = _rows(400869820, [*_r(282, 285), *_r(290, 296)])
    drives = dict(zip(plays["id"].cast(pl.Utf8).str.slice(-4), plays["fixed_drive"], strict=True))
    assert len({drives[t] for t in _r(282, 285) if t in drives}) == 1
    assert len({drives[t] for t in _r(290, 296)}) == 1
    assert drives["0290"] == drives["0285"] + 1
    assert plays.filter(pl.col("fixed_drive") == drives["0290"])["fixed_drive_result"].unique().to_list() == [
        "Missed field goal"
    ]


def test_a_stale_overtime_filing_is_dropped():
    """401282717: the copies of the second-overtime drives under period 5 sorted ahead of the first
    overtime, one of them untyped and one a text glued from four plays: a false start, a completion and
    a run that never happened (Penn State 8 penalties for 59 yards and Sean Clifford 20 of 36; ESPN's box
    has 7 penalties)."""
    plays = _plays(401282717)
    tails = plays["id"].cast(pl.Utf8).str.slice(-9)
    assert not tails.is_in(["105000001", "105000004", "105000006"]).any()
    first_ot = plays.filter(pl.col("period.number") >= 5).row(0, named=True)
    assert first_ot["id"] == 401282717105000202 and first_ot["start.yardsToEndzone"] == 25
    box = _run(401282717)[1]["advBoxScore"]
    team = box["team"] if isinstance(box["team"], pl.DataFrame) else pl.DataFrame(box["team"])
    assert team.filter(pl.col("pos_team") == 213)["penalties"].item() == 7
    passing = box["pass"] if isinstance(box["pass"], pl.DataFrame) else pl.DataFrame(box["pass"])
    assert passing.filter(pl.col("passer_player_name") == "Sean Clifford")["Comp"].item() == 19


def test_an_overtime_snap_that_twins_only_a_possessions_opening_is_kept():
    """Every overtime possession opens 1st and 10 at the 25, so that state is no evidence of a copy."""
    rows = {
        "drive.id": ["d", "d"],
        "start.team.id": [1, 1],
        "start.down": [1, 1],
        "start.distance": [10, 10],
        "start.yardsToEndzone": [25, 25],
        "end.down": [2, 2],
        "end.yardsToEndzone": [25, 25],
        "period.number": [5, 6],
        "type.text": ["Pass Incompletion", "Pass Incompletion"],
        "text": ["a pass incomplete", "a pass incomplete"],
    }
    assert _drop_overtime_refilings(pl.DataFrame(rows)).height == 2
    later = dict(rows, **{"start.down": [2, 2], "start.distance": [7, 7], "start.yardsToEndzone": [22, 22]})
    assert _drop_overtime_refilings(pl.DataFrame(later))["period.number"].to_list() == [6]


def test_one_twin_among_an_overtimes_snaps_drops_nothing():
    """One ESPN drive holds a team's first- and second-overtime possessions (as 400869820's does), and each has
    a 2nd and 10 incompletion at the 25, here in the same words. That one twin is no stale filing: the first
    possession and its touchdown stay."""
    rows = {
        "drive.id": ["d"] * 6,
        "start.team.id": [1] * 6,
        "start.down": [1, 2, 3, 1, 2, 3],
        "start.distance": [10, 10, 10, 10, 10, 10],
        "start.yardsToEndzone": [25, 25, 25, 25, 25, 25],
        "end.down": [2, 3, 0, 2, 3, 4],
        "end.yardsToEndzone": [25, 25, 0, 25, 25, 25],
        "period.number": [5, 5, 5, 6, 6, 6],
        "type.text": ["Pass Incompletion", "Pass Incompletion", "Passing Touchdown"] + ["Pass Incompletion"] * 3,
        "text": ["a pass incomplete", "b pass incomplete", "c pass for a touchdown", "d", "b pass incomplete", "f"],
        "scoringPlay": [False, False, True, False, False, False],
    }
    assert _drop_overtime_refilings(pl.DataFrame(rows)).height == 6


def _one_drive_two_overtimes(texts: list[str]) -> pl.DataFrame:
    """Team 1's possessions of the first and second overtimes in one ESPN drive, each three incompletions from
    the 25 and a missed field goal, at the same score."""
    return pl.DataFrame(
        {
            "drive.id": ["d"] * 8,
            "start.team.id": [1] * 8,
            "start.down": [1, 2, 3, 4] * 2,
            "start.distance": [10] * 8,
            "start.yardsToEndzone": [25] * 8,
            "end.down": [2, 3, 4, 1] * 2,
            "end.yardsToEndzone": [25, 25, 25, 75] * 2,
            "period.number": [5] * 4 + [6] * 4,
            "type.text": ["Pass Incompletion"] * 3
            + ["Field Goal Missed"]
            + ["Pass Incompletion"] * 3
            + ["Field Goal Missed"],
            "text": texts,
            "awayScore": [17] * 8,
            "homeScore": [17] * 8,
            "scoringPlay": [False] * 8,
        }
    )


def test_two_possessions_in_one_drive_that_repeat_their_states_are_both_kept():
    """Two real possessions can repeat every state, the 2nd and 10 and 3rd and 10 incompletions at the 25 included,
    and the scoreboard with them; their words differ. Matched on state alone the first-overtime possession, its
    opening snap included, was dropped as a stale copy."""
    texts = ["A pass incomplete to B", "A pass incomplete to C", "A pass incomplete to D", "E 42 yd FG MISSED"]
    texts += ["A pass incomplete to F", "A pass incomplete to B", "A pass incomplete", "E 42 yd FG BLOCKED"]
    real = _one_drive_two_overtimes(texts)
    assert _drop_overtime_refilings(real).equals(real)
    # the same plays in the same words twice: the first-overtime rows are a copy of the second's
    copy = _one_drive_two_overtimes(texts[4:] * 2)
    assert _drop_overtime_refilings(copy)["period.number"].to_list() == [6] * 4
    # a copy keeps its scoring row
    scored = copy.with_columns(scoringPlay=pl.Series([False, False, True, False] * 2))
    assert _drop_overtime_refilings(scored)["period.number"].to_list() == [5, 6, 6, 6, 6]


def test_two_twins_cannot_erase_a_distinct_fourth_down():
    texts = ["A pass incomplete", "B pass incomplete", "C pass incomplete", "D 42 yd FG MISSED"]
    both = _one_drive_two_overtimes(texts + [*texts[:3], "E 42 yd FG MISSED"])
    assert _drop_overtime_refilings(both).equals(both)
    incomplete = both.with_columns(pl.when(pl.col("start.down") != 4).then(pl.col("end.down")).alias("end.down"))
    assert _drop_overtime_refilings(incomplete).equals(incomplete)
    # When the last snap repeats a previous one, it still needs its own witness.
    first = both.head(4)
    repeated = pl.concat(
        [first, first.slice(1, 1), first.with_columns(pl.lit(6, dtype=pl.Int64).alias("period.number"))]
    )
    assert _drop_overtime_refilings(repeated).equals(repeated)


def test_concatenated_overtime_play_needs_its_retained_source():
    from sportsdataverse.validation.pbp_invariants import _stale_overtime_filings

    summary = _summary(401282717)
    processed = set(_plays(401282717)["id"].to_list())
    pasted = {401282717105000004}
    assert _stale_overtime_filings(summary, pasted, processed) == pasted
    assert _stale_overtime_filings(summary, pasted, processed - {401282717105000205}) == set()


def test_only_the_retained_filing_can_witness_a_chain_of_copies():
    from sportsdataverse.validation.pbp_invariants import _stale_overtime_filings

    summary = _summary(401282717)
    drive = next(d for d in summary["drives"]["previous"] if d.get("id") == "40128271727")
    snap = next(p for p in drive["plays"] if p["id"] == "401282717106000227")
    copies = [dict(snap, id=str(label), period={"number": label}) for label in (5, 6, 7)]
    summary["drives"] = {"previous": [{**drive, "plays": copies}]}
    assert _stale_overtime_filings(summary, {5, 6}, {7}) == {5, 6}
    assert _stale_overtime_filings(summary, {5, 6, 7}, set()) == set()
    assert _stale_overtime_filings(summary, {5, 7}, {6}) == set()


def test_a_copied_label_takes_a_one_snap_filing_on_state_and_score():
    """401282717's one-snap copy (an untyped row in another passer's words) goes because the same label holds a
    copy matched on words; with no such copy in the game, a snap that matches on state and score alone stays."""
    one = {
        "drive.id": ["e", "e"],
        "start.team.id": [2, 2],
        "start.down": [3, 3],
        "start.distance": [4, 4],
        "start.yardsToEndzone": [4, 4],
        "end.down": [4, 4],
        "end.yardsToEndzone": [4, 4],
        "period.number": [5, 6],
        "type.text": [None, "Pass Incompletion"],
        "text": ["G pass incomplete", "H pass incomplete"],
        "awayScore": [17, 17],
        "homeScore": [17, 17],
        "scoringPlay": [False, False],
    }
    alone = pl.DataFrame(one)
    assert _drop_overtime_refilings(alone).height == 2
    copied = _one_drive_two_overtimes(
        ["A pass incomplete to F", "A pass incomplete to B", "A pass incomplete", "x"] * 2
    )
    both = pl.concat([copied, alone], how="diagonal_relaxed")
    assert _drop_overtime_refilings(both)["text"].to_list()[-1:] == ["H pass incomplete"]
    assert _drop_overtime_refilings(both).height == 5
    # a different score is no match
    other = alone.with_columns(homeScore=pl.Series([17, 20]))
    assert _drop_overtime_refilings(pl.concat([copied, other], how="diagonal_relaxed")).height == 6


def test_a_copied_label_takes_no_two_possession_drive_on_state_and_score():
    """Under a label that holds a word-matched copy, another drive's two real possessions that repeat their states
    and the score, in other words, both stay: the state-and-score match takes a one-snap filing only."""
    copied = _one_drive_two_overtimes(
        ["A pass incomplete to F", "A pass incomplete to B", "A pass incomplete", "x"] * 2
    )
    texts = ["G pass incomplete to H", "G pass incomplete to J", "G pass incomplete to K", "L 40 yd FG MISSED"]
    texts += ["G pass incomplete to M", "G pass incomplete to N", "G pass incomplete", "L 40 yd FG BLOCKED"]
    real = _one_drive_two_overtimes(texts).with_columns(pl.lit("e").alias("drive.id"), pl.lit(2).alias("start.team.id"))
    kept = _drop_overtime_refilings(pl.concat([copied, real], how="diagonal_relaxed"))
    assert kept.height == 4 + 8 and kept.filter(pl.col("drive.id") == "e").height == 8


@pytest.mark.parametrize(
    ("game_id", "teams", "winner"),
    [
        # 2019 rule, sixth overtime: Virginia Tech (259) and North Carolina (153) miss in the fifth, North
        # Carolina misses and Virginia Tech converts in the sixth. ESPN gives none of the four a start team.
        (401112489, {"105000320": 259, "105000319": 153, "105000318": 153, "105000321": 259}, "105000321"),
        # Houston (248) converts in the third overtime; UTSA's miss is not in the feed
        (401426542, {"105000010": 248}, "105000010"),
    ],
)
def test_an_overtime_try_filed_with_no_team_is_the_scorers_or_its_drives(game_id, teams, winner):
    rows = _rows(game_id, list(teams))
    assert dict(zip(rows["id"].cast(pl.Utf8).str.slice(-9), rows["start.pos_team.id"], strict=True)) == teams
    (won,) = rows.filter(pl.col("id").cast(pl.Utf8).str.ends_with(winner)).iter_rows(named=True)
    assert won["wp_after"] == 1.0 and won["wpa"] > 0.4


def test_gapped_clock_uses_only_the_selected_quarters_and_omits_overtime_time():
    game_id = 243040130
    proc, _ = _run(game_id)
    drives = _summary(game_id)["drives"]
    split = proc.create_drive_summary(proc.plays_frame, drives, periods={1, 3})["teams"]
    assert {
        team: (stats["largest_lead"], stats["time_leading_seconds"], stats["time_tied_seconds"])
        for team, stats in split.items()
    } == {"130": (0, 0, 512), "127": (7, 1288, 512)}

    ot = proc.create_drive_summary(proc.plays_frame, drives, periods="ot")["teams"]
    assert {team: stats["largest_lead"] for team, stats in ot.items()} == {"130": 8, "127": 0}
    for stats in ot.values():
        assert "time_leading_seconds" not in stats
        assert "time_tied_seconds" not in stats


@pytest.mark.parametrize(("game_id", "teams"), [(401677087, ("23", "58")), (401762461, ("2711", "249"))])
def test_an_overtime_drive_books_no_time_of_possession(game_id, teams):
    """ESPN stamps some overtime-only drives 15:00: San José State's two (3,846 s of possession in a 3,600 s
    game) and North Texas's one in 2025."""
    proc, _ = _run(game_id)
    drives = _summary(game_id)["drives"]
    ot = proc.create_drive_summary(proc.plays_frame, drives, periods="ot")
    assert {t: (ot["teams"][t]["top_seconds"], ot["teams"][t]["drives_over_5min"]) for t in teams} == {
        t: (0, 0) for t in teams
    }
    for tid in teams:
        for counter in ("drives_under_1min", "drives_under_2min", "scoring_drives_under_2min"):
            assert ot["teams"][tid][counter] == 0
    full = proc.create_drive_summary(proc.plays_frame, drives)
    assert sum(full["teams"][t]["top_seconds"] for t in teams) <= 3600


def test_an_overtime_drive_filed_in_regulation_books_to_overtime():
    """401112489: ESPN starts Virginia Tech's second-overtime touchdown drive and its third- and fourth-
    overtime field goal tries in periods 2, 3 and 4, so its second quarter read three touchdown drives
    (the linescore has 14 points) and its overtime three drives of six."""
    proc, _ = _run(401112489)
    drives = _summary(401112489)["drives"]
    second = proc.create_drive_summary(proc.plays_frame, drives, periods={2})
    assert second["teams"]["259"]["td_drives"] == 2
    ot = proc.create_drive_summary(proc.plays_frame, drives, periods="ot")
    assert {t: ot["teams"][t]["total_drives"] for t in ("259", "153")} == {"259": 6, "153": 6}


def test_a_duplicated_first_snap_opens_no_possession():
    """263630135: ESPN files Minnesota's first overtime snap twice, "1st and 0" and "1st and 10" at the 25, with the
    same text. Counted as a possession, the copy put Texas Tech's winning drive in a second overtime the game did
    not have, and every Texas Tech snap read the tie value."""
    ot = _plays(263630135).filter(pl.col("period.number") >= 5)
    assert (ot["period"] == 5).all()
    ttu = ot.filter((pl.col("start.pos_team.id") == 2641) & (pl.col("type.text") != "Penalty"))
    assert ttu.height >= 4 and ttu["wp_before"].n_unique() == ttu.height


def test_no_extra_point_kick_in_an_overtime_that_forces_a_two_point_try():
    """From the third overtime on (2006 rules) a touchdown's try is a two-point try. 262430066's late-filed PAT
    opened two possessions, which put Iowa State's second-overtime PAT in the third overtime."""
    ot = _plays(262430066).filter(pl.col("period.number") >= 5)
    kicks = ot.filter(pl.col("type.text").is_in(["Extra Point Good", "Extra Point Missed", "Blocked PAT"]))
    assert kicks.height > 0 and kicks["period"].max() <= 6
    assert ot["period"].max() == 7


def test_the_header_count_caps_the_overtimes():
    """293250087 (two overtimes in the header's linescores) files its overtime plays twice and out of order:
    counted possession by possession they make more overtimes than the game had."""
    proc, _ = _run(293250087)
    frame = proc.plays_frame.sort("game_play_number")
    uncapped = _ot_possession_periods(frame)
    assert uncapped is not None and uncapped.max() > 6
    assert frame["period"].max() == 6


def test_defensive_return_does_not_give_the_scorer_possession():
    """Exercise missing-team recovery on Toledo's PAT returned by Pitt and Pitt's OT pass.

    The capture has both start teams. Mask them and present the return with an overtime
    label and two-point wording to exercise the fallback on both scoring plays.
    """
    plays = _plays(401677180)
    pair = plays.filter(pl.col("id").is_in([401677180101885703, 401677180107320276]))
    assert pair["start.pos_team.id"].to_list() == [2649, 221]
    assert pair["EP_end"][0] == -2
    missing = pair.with_columns(
        pl.lit(None, dtype=pl.String).alias("start.team.id"),
        pl.lit(7).alias("period.number"),
        pl.col("text").str.replace("PAT", "Two-Point"),
    )
    init = {"homeTeamId": 2649, "homeTeamAbbrev": "TOL", "awayTeamId": 221, "awayTeamAbbrev": "PITT"}
    override = _ot_try_team(_summary(401677180)["scoringPlays"], init, missing.columns)
    assert missing.select(override).to_series().to_list() == [None, 221]


def test_raw_defensive_return_cannot_credit_the_returning_team_with_possession():
    """Replay the intercepted Clemson-NC State try before defensive-return normalization."""
    summary = _summary(272650152)
    play = next(p for d in summary["drives"]["previous"] for p in d["plays"] if p["id"] == "272650152179")
    row = pl.DataFrame(
        {
            "id": [play["id"]],
            "type.text": ["Two Point Pass"],
            "text": [play["text"]],
            "scoringPlay": [play["scoringPlay"]],
            "start.team.id": [None],
            "period.number": [7],
        }
    )
    init = {"homeTeamId": 152, "homeTeamAbbrev": "NCST", "awayTeamId": 228, "awayTeamAbbrev": "CLEM"}
    assert row.select(_ot_try_team(summary["scoringPlays"], init, row.columns)).item() is None


def test_shootout_slots_are_independent_when_one_team_is_filed_first():
    """Group Jacksonville State and Ohio attempts by team instead of round, hiding one label per team."""
    attempts = (
        _plays(401866418)
        .filter(pl.col("period").is_in([7, 8]) & pl.col("type.text").is_in(["Two Point Pass", "Two Point Rush"]))
        .sort("start.pos_team.id", "period")
    )
    assert attempts["period"].to_list() == [7, 8, 7, 8]
    early = attempts.with_columns(pl.Series("period.number", [7, 5, 5, 8]))
    derived = dict(enumerate(attempts["period"].to_list()))
    _shootout_slot_periods(_OvertimeRows(early), derived, list(derived), (55, 195), 8, 7)
    assert list(derived.values()) == attempts["period"].to_list()


def test_shootout_attempt_numbered_before_the_first_legal_round():
    """Mislabel Alabama's first shootout pass as OT2. Auburn's OT3 and Alabama's OT4 stay anchored."""
    plays = _plays(401282146)
    early = plays.with_columns(
        pl.when(pl.col("id") == 401282146108360259).then(6).otherwise(pl.col("period.number")).alias("period.number")
    )
    periods = _ot_possession_periods(early, overtimes=4)
    assert periods is not None
    assert early["period.number"].tail(3).to_list() == [6, 7, 8]
    assert periods.tail(3).to_list() == [7, 7, 8]
    assert periods.equals(plays["period"])


def test_numbered_shootout_penalties_follow_the_reassigned_attempt():
    """File both San José State flags and Eget's ensuing OT3 attempt under OT2."""
    plays = _plays(401677087)
    ids = [401677087105302809, 401677087105302811, 401677087105302815]
    affected = pl.col("id").is_in(ids)
    early = plays.with_columns(pl.when(affected).then(6).otherwise(pl.col("period.number")).alias("period.number"))
    periods = _ot_possession_periods(early, overtimes=5)
    assert periods is not None
    assert early.filter(affected)["period.number"].to_list() == [6, 6, 6]
    assert early.with_columns(periods).filter(affected)["period"].to_list() == [7, 7, 7]
    assert periods.equals(plays["period"])


def test_a_numbered_row_anchors_the_count_forward_only():
    """Teams 1 and 2, team 1 first in the first overtime, so team 2 first in the second (possession 2)."""
    other = {1: 2, 2: 1}
    assert _anchored_possession(0, 6, 2, 1, other) == 2  # a missing possession: forward
    assert _anchored_possession(1, 6, 1, 1, other) == 3  # team 1 second in the second overtime
    assert _anchored_possession(5, 6, 2, 1, other) == 5  # a score filed late: never back
    assert _anchored_possession(0, 8, 1, 1, other) == 2  # at most one overtime at a time


def _ot_rows(types: list[str], texts: list[str], labels: list[int]) -> _OvertimeRows:
    n = len(types)
    return _OvertimeRows(
        pl.DataFrame(
            {
                "period.number": labels,
                "start.pos_team.id": [1] * n,
                "type.text": types,
                "text": texts,
                "start.down": [1] * n,
                "start.distance": [10] * n,
                "start.yardsToEndzone": [3] * n,
                "end.down": [1] * n,
                "end.yardsToEndzone": [3] * n,
                "scoringPlay": [True] * n,
            }
        )
    )


def test_a_try_after_its_touchdown_is_its_own_not_a_shootout_attempt():
    rows = _ot_rows(
        ["Passing Touchdown", "Two Point Pass"], ["A pass for a TOUCHDOWN", "two-point pass failed"], [5, 5]
    )
    assert rows.own_try(1, 0) and not rows.shootout_attempt(1, 0, 2)
    # a touchdown whose text names its try already, or a try ESPN labels a later overtime, is an attempt
    named = _ot_rows(
        ["Passing Touchdown", "Two Point Pass"], ["A 3 yd pass (Two-Point Pass Conversion Failed)", ""], [5, 5]
    )
    assert not named.own_try(1, 0) and named.shootout_attempt(1, 0, 2)
    later = _ot_rows(["Passing Touchdown", "Two Point Pass"], ["A pass for a TOUCHDOWN", ""], [6, 7])
    assert not later.own_try(1, 0)


@pytest.mark.parametrize("pid", ["401858224837", "401858224883"])
def test_touchdown_with_an_inline_pass_or_rush_attempt_has_already_taken_its_try(pid):
    plays = (p for d in _summary(401858224)["drives"]["previous"] for p in d["plays"])
    td = next(p for p in plays if p["id"] == pid)
    rows = _ot_rows([td["type"]["text"], "Two Point Pass"], [td["text"], ""], [5, 5])
    assert not rows.own_try(1, 0)
    assert rows.shootout_attempt(1, 0, 4)


def _fixed_drives(game_id: int, tails: list[str]) -> dict[str, int]:
    plays = _rows(game_id, tails)
    return dict(zip(plays["id"].cast(pl.Utf8).str.slice(-4), plays["fixed_drive"], strict=True))


def test_a_possession_after_a_try_opens_a_fixed_drive():
    """262430066: Iowa State's second-overtime PAT (6199) and its third-overtime possession, a 25-yard touchdown
    on the first snap (6200) and its try (6201), share one ESPN drive and one team. The try ends the possession;
    the touchdown's own try row does not stop the next snap opening the drive."""
    drives = _fixed_drives(262430066, ["6196", "6199", "6200", "6201", "6202"])
    assert drives["6196"] == drives["6199"]
    assert drives["6200"] == drives["6199"] + 1 == drives["6201"]
    assert drives["6202"] == drives["6201"] + 1


def test_a_flag_before_the_try_stays_with_its_touchdown():
    """312742426: Navy's flag (6222) between its touchdown (6215) and its PAT (6226) is the touchdown's possession,
    and Air Force's snap (6243) that ESPN numbers after its PAT (6244) continues the drive it opened."""
    drives = _fixed_drives(312742426, ["6215", "6222", "6226", "6228", "6244", "6243"])
    assert drives["6215"] == drives["6222"] == drives["6226"]
    assert drives["6228"] == drives["6226"] + 1
    assert drives["6243"] == drives["6244"]


def test_a_blocked_pat_ends_an_overtime_possession():
    """A blocked kick is a try (``Blocked PAT``): retyped so, 262430066's 6199 still ends Iowa State's possession."""
    frame = _run(262430066)[0].plays_frame.sort("game_play_number")
    blocked = frame.with_columns(
        pl.when(pl.col("id").cast(pl.Utf8).str.ends_with("066199"))
        .then(pl.lit("Blocked PAT"))
        .otherwise(pl.col("type.text"))
        .alias("type.text")
    )
    out = add_fixed_drives_series(blocked, ot_drive_ids=True)
    drives = dict(zip(out["id"].cast(pl.Utf8).str.slice(-4), out["fixed_drive"], strict=True))
    assert drives["6200"] == drives["6199"] + 1


@pytest.mark.parametrize(("game_id", "teams"), [(401112081, ("239", "2628")), (400787460, ("2026", "2653"))])
def test_an_overtime_drive_books_to_the_overtime_of_its_plays(game_id, teams):
    """ESPN files every overtime drive of 401112081 (three overtimes, 2019) and 400787460 (three, 2015) under
    period 5; each team's three possessions book one to each overtime, as the plays frame counts them."""
    proc, _ = _run(game_id)
    drives = _summary(game_id)["drives"]
    for period in (5, 6, 7):
        one = proc.create_drive_summary(proc.plays_frame, drives, periods={period})
        assert {t: one["teams"][t]["total_drives"] for t in teams} == dict.fromkeys(teams, 1)


def test_mixed_offenses_keep_the_filed_drive_period():
    """ESPN starts Louisiana's drive 29 in Q4 but files both offenses' overtime possessions there."""
    proc, _ = _run(400869820)
    drives = _summary(400869820)["drives"]["previous"]
    mixed = next(d for d in drives if str(d["id"]) == "40086982029")
    summary = proc.create_drive_summary(proc.plays_frame, [mixed])
    assert [(row["period"], row["top_seconds"]) for row in summary["chart"]] == [(4, 0)]


@pytest.mark.parametrize(
    ("game_id", "first_id", "totals"),
    [
        (401112081, "40111208125", [(4, 25, "TD"), (5, 25, "TD")]),  # TCU
        (400787460, "40078746030", [(5, 25, "TD"), (4, 4, "FG")]),  # Appalachian State
    ],
)
def test_combined_overtime_drive_matches_the_original_possessions(game_id, first_id, totals):
    """Replay two consecutive possessions under one ESPN drive id and compare to the captured grouping."""
    original, _ = _run(game_id)
    summary = _summary(game_id)
    drives = summary["drives"]["previous"]
    i = next(i for i, d in enumerate(drives) if d.get("id") == first_id)
    first, second = drives[i : i + 2]
    team = first["team"]["id"]
    assert team == second["team"]["id"]
    combined = {
        **first,
        "plays": first["plays"] + second["plays"],
        "yards": first["yards"] + second["yards"],
        "offensivePlays": first["offensivePlays"] + second["offensivePlays"],
    }
    captured = drives.copy()
    drives[i : i + 2] = [combined]
    proc = CFBPlayProcess(gameId=game_id, join_participants=False, odds_override=ODDS)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    for period, expected in enumerate(totals, 5):
        reference = original.create_drive_summary(original.plays_frame, captured, periods={period})
        actual = proc.create_drive_summary(proc.plays_frame, drives, periods={period})
        (row,) = [r for r in actual["chart"] if r["team_id"] == team]
        assert (row["plays"], row["yards"], row["result"]) == expected
        (source,) = [r for r in reference["chart"] if r["team_id"] == team]
        assert row["end_spot"] == source["end_spot"] == (first, second)[period - 5]["end"]["text"]
        assert actual["teams"][team] == reference["teams"][team]
        assert actual["longPlays"] == reference["longPlays"]
        assert [r["period"] for r in actual["scores"]] == [period, period]


def test_reconstructed_drive_includes_kneels_in_play_count_and_yards():
    """Replay Jacksonville State's 11-play, 55-yard possession ending in two kneels and a missed kick."""
    from sportsdataverse.cfb.cfb_drive_summary import _ot_part

    drive = next(d for d in _summary(401866418)["drives"]["previous"] if d["id"] == "40186641825")
    rows = {str(row["id"]): row for row in _plays(401866418).iter_rows(named=True)}
    plays = [
        p
        for p in drive["plays"]
        if p["id"] in rows and p["type"]["text"] in ("Rush", "Pass Reception", "Pass Incompletion", "Field Goal Missed")
    ]
    members = [rows[p["id"]] for p in plays]
    assert [r["statYardage"] for r in members if r["kneel_down"] and not r["scrimmage_play"]] == [-1, -2]
    rebuilt = _ot_part(drive, plays, members)
    assert (rebuilt["offensivePlays"], rebuilt["yards"]) == (drive["offensivePlays"], drive["yards"])


def test_a_repeated_live_drive_uses_the_record_with_surviving_plays():
    """TCU's second possession was labelled period 5 and the surviving plays put it in period 6."""
    proc, _ = _run(401112081)
    drives = _summary(401112081)["drives"]["previous"]
    current = next(d for d in drives if d["id"] == "40111208126")
    stale = {**current, "plays": [{**p, "id": "0"} for p in current["plays"]]}
    reference = proc.create_drive_summary(proc.plays_frame, [current], periods={6})
    assert len(reference["chart"]) == 1
    for live in ({"previous": [stale], "current": current}, [stale, current], [current, stale]):
        actual = proc.create_drive_summary(proc.plays_frame, live, periods={6})
        assert actual["chart"] == reference["chart"]
        assert proc.create_drive_summary(proc.plays_frame, live, periods={5}) is None


def test_live_overtime_subset_keeps_the_mixed_drive_in_its_filed_quarter():
    """Replay the overtime portion of a Q4 drive as a repeated drives.current record."""
    proc, _ = _run(323152633)
    original = next(d for d in _summary(323152633)["drives"]["previous"] if d["id"] == "32315263325")
    frame = proc.plays_frame
    kept = set(frame["id"].cast(pl.String).to_list())
    assert {p["period"]["number"] >= 5 for p in original["plays"] if p["id"] in kept} == {False, True}
    current = {**original, "plays": [p for p in original["plays"] if p["period"]["number"] >= 5]}
    reference = proc.create_drive_summary(frame, [original], periods={4})
    assert len(reference["chart"]) == 1
    for live in ({"previous": [original], "current": current}, [original, current]):
        assert proc.create_drive_summary(frame, live, periods={4})["chart"] == reference["chart"]
        assert proc.create_drive_summary(frame, live, periods="ot") is None


def test_a_stale_overtime_filing_is_a_documented_drop():
    """The dropped copies of 401282717's second-overtime drives are not unexplained drops: the rule counts no
    more with them in the summary than with them taken out (108 against 104 when it counted them)."""
    import copy

    from sportsdataverse.validation.pbp_invariants import evaluate

    def unexplained(summary: dict) -> int:
        (rule,) = [
            r for r in evaluate(_plays(401282717), summary=summary, league="cfb") if r.rule == "plays.unexplained_drop"
        ]
        return rule.n_violations

    summary = _summary(401282717)
    stale = ("105000001", "105000002", "105000003", "105000004", "105000006")
    without = copy.deepcopy(summary)
    for drive in without["drives"]["previous"]:
        drive["plays"] = [p for p in drive["plays"] if not str(p["id"]).endswith(stale)]
    assert unexplained(summary) <= unexplained(without)


def _unexplained_drops(frame: pl.DataFrame, summary: dict, league: str) -> int:
    from sportsdataverse.validation.pbp_invariants import evaluate

    (rule,) = [r for r in evaluate(frame, summary=summary, league=league) if r.rule == "plays.unexplained_drop"]
    return rule.n_violations


def test_a_stale_overtime_filing_is_documented_only_for_cfb_and_while_its_witnesses_stay():
    """NFLPlayProcess drops no stale overtime filing, so the NFL gate excuses none; and a CFB frame that lost the
    later filing the copy matched is not excused either."""
    frame, summary = _plays(401282717), _summary(401282717)
    cfb = _unexplained_drops(frame, summary, "cfb")
    assert _unexplained_drops(frame, summary, "nfl") == cfb + 5
    # 401282717106000227 witnesses Penn State's copied drive: without it, it and the four copied snaps count
    witness_gone = frame.filter(pl.col("id") != 401282717106000227)
    assert _unexplained_drops(witness_gone, summary, "cfb") == cfb + 1 + 4


@pytest.mark.parametrize("league", ["cfb", "nfl"])
def test_missing_play_with_string_period_counts_the_same_as_numeric_period(league):
    frame, summary = _plays(401282717), _summary(401282717)
    expected = _unexplained_drops(frame, summary, league)
    for drive in summary["drives"]["previous"]:
        for play in drive["plays"]:
            play["period"]["number"] = str(play["period"]["number"])
    assert _unexplained_drops(frame, summary, league) == expected


def _raw_drive(team: str | None) -> dict:
    """One drive, a snap filed under period 5 and again under 6 in the same words, ``team`` as start team."""

    def play(pid: str, period: int, down: int) -> dict:
        start = {"down": down, "distance": 10, "yardsToEndzone": 25}
        if team is not None:
            start["team"] = {"id": team}
        return {
            "id": pid,
            "period": {"number": period},
            "type": {"text": "Pass Incompletion"},
            "text": f"A pass incomplete on {down}",
            "start": start,
            "end": {"down": down + 1, "yardsToEndzone": 25},
            "awayScore": 7,
            "homeScore": 7,
            "scoringPlay": False,
        }

    plays = [play("15", 5, 2), play("16", 5, 3), play("25", 6, 2), play("26", 6, 3)]
    return {"drives": {"previous": [{"id": "9", "plays": plays}]}}


def test_a_missing_team_id_matches_no_snap_when_the_invariant_rebuilds_the_filing():
    """The processor never pairs a snap with a null team; the invariant's rebuilt key keeps it null, not "None"."""
    from sportsdataverse.validation.pbp_invariants import _stale_overtime_filings

    assert _stale_overtime_filings(_raw_drive("1"), {15, 16}, {25, 26}) == {15, 16}
    assert _stale_overtime_filings(_raw_drive(None), {15, 16}, {25, 26}) == set()


@pytest.mark.parametrize("missing", [("text",), ("type",), ("text", "type")])
def test_stale_overtime_validation_with_missing_text_columns(missing):
    """Remove whole fields from the Illinois-Penn State capture. Without descriptions
    matching states alone cannot excuse any drops. Missing type labels still allow word matches."""
    from sportsdataverse.validation.pbp_invariants import _stale_overtime_filings

    summary = _summary(401282717)
    for drive in summary["drives"]["previous"]:
        for play in drive["plays"]:
            for key in missing:
                play.pop(key, None)
    stale = {401282717105000001, 401282717105000002, 401282717105000003, 401282717105000004, 401282717105000006}
    processed = set(_plays(401282717)["id"].to_list())
    assert _stale_overtime_filings(summary, stale, processed) == (set() if "text" in missing else stale)


def test_adjacent_texted_copy_uses_the_same_witness_as_the_processor():
    from sportsdataverse.validation.pbp_invariants import _stale_overtime_filings

    summary = _summary(401282717)
    plays = next(d for d in summary["drives"]["previous"] if d["id"] == "40128271727")["plays"]
    index = next(i for i, p in enumerate(plays) if p["id"] == "401282717106000227")
    # Make room for an earlier copy of the captured second-down snap.
    plays[index - 1].update(id="401282717106000225", sequenceNumber="106000225")
    plays.insert(index, dict(plays[index], id="401282717106000226", sequenceNumber="106000226"))
    proc = CFBPlayProcess(gameId=401282717, join_participants=False, odds_override=ODDS)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    processed = set(proc.plays_frame["id"].to_list())
    assert 401282717106000226 not in processed and 401282717106000227 in processed
    stale = {401282717105000004}
    assert _stale_overtime_filings(summary, stale, processed) == stale
    assert _stale_overtime_filings(summary, stale, processed - {401282717106000227}) == set()


def test_the_invariant_drops_textless_echoes_before_it_rebuilds_the_filing():
    """Period-5 snap 15 and its textless echo 16 (same type and state), and 15 again in period 6 (25). The processor
    drops 16 as an echo, then 15 as a one-snap stale filing; rebuilt with the echo, the filing had two snaps and
    one match, and 15 was reported as an unexplained drop."""
    from sportsdataverse.validation.pbp_invariants import _stale_overtime_filings

    summary = _raw_drive("1")
    plays = summary["drives"]["previous"][0]["plays"]
    echo = {**plays[0], "id": "16", "text": ""}
    summary["drives"]["previous"][0]["plays"] = [plays[0], echo, plays[2]]
    assert 15 in _stale_overtime_filings(summary, {15, 16}, {25})


def test_the_header_names_the_overtime_count_or_nothing():
    def header(linescores: int, status: str) -> dict:
        competitor = {"linescores": [{"value": 0}] * linescores}
        return {"competitions": [{"competitors": [competitor, competitor], "status": {"type": {"detail": status}}}]}

    assert _linescore_overtimes(header(7, "Final/OT")) == 3  # listed one by one, whatever the status says
    assert _linescore_overtimes(header(5, "Final/3OT")) == 3  # folded linescores, a counted status (2004)
    assert _linescore_overtimes(header(5, "Final/OT")) is None  # folded both ways: says nothing


def _ot_frame(plays: list[tuple], season: int = 2015) -> pl.DataFrame:
    """Overtime rows of a ``season`` game, team 1 at home: ``(label, team, type, down, distance, to go, end down,
    end to go, scoring)`` each."""
    cols = ["period.number", "start.pos_team.id", "type.text", "start.down", "start.distance"]
    cols += ["start.yardsToEndzone", "end.down", "end.yardsToEndzone", "scoringPlay"]
    frame = pl.DataFrame([dict(zip(cols, p, strict=True)) for p in plays], infer_schema_length=None)
    return frame.with_columns(
        id=pl.int_range(1, frame.height + 1, dtype=pl.Int64),
        text=pl.col("type.text"),
        season=pl.lit(season),
        homeTeamId=pl.lit(1),
        awayTeamId=pl.lit(2),
    )


#: First overtime: team 1 opens with a flag (1st and 15 from the 30) and scores, team 2 scores
_FLAG_FIRST_OT = [
    (5, 1, "Penalty", 1, 10, 25, 1, 30, False),
    (5, 1, "Rush", 1, 15, 30, 2, 20, False),
    (5, 1, "Passing Touchdown", 2, 5, 20, None, None, True),
    (5, 1, "Extra Point Good", None, None, None, None, None, True),
    (5, 2, "Rush", 1, 10, 25, 2, 8, False),
    (5, 2, "Rushing Touchdown", 2, 8, 8, None, None, True),
    (5, 2, "Extra Point Good", None, None, None, None, None, True),
]


@pytest.mark.parametrize(("end_down", "spot", "expected"), [(1, 25, 1), (None, None, 2), (1, 20, 2)])
def test_fourth_down_continuation_needs_a_known_matching_end(end_down, spot, expected):
    rows = _OvertimeRows(
        _ot_frame(
            [
                (5, 2, "Pass Incompletion", 4, 10, 40, end_down, spot, False),
                (5, 2, "Rush", 1, 10, 25, 2, 8, False),
            ]
        )
    )
    possession, team, opened = rows.advance(1, 0, 1, 2, None, None)
    assert (possession, team, opened) == (expected, 2, expected == 2)


def test_a_first_possession_that_opens_with_a_flag_is_the_first():
    """Team 2 goes second in the first overtime and first in the second; read from team 2's first snap at the 25,
    its two possessions were one overtime's."""
    second = [
        (5, 2, "Rush", 1, 10, 25, 4, 20, False),
        (5, 2, "Field Goal Good", 4, 5, 20, None, None, True),
        (5, 1, "Rush", 1, 10, 25, 4, 22, False),
        (5, 1, "Field Goal Missed", 4, 7, 22, None, None, False),
    ]
    periods = _ot_possession_periods(_ot_frame(_FLAG_FIRST_OT + second))
    assert periods is not None and periods.to_list() == [5] * 7 + [6] * 4
    # a flag-opened possession of one snap (a touchdown from the 30) is no possession of the other team's before
    # team 2's first snap at the 25, so it is the first possession by its own opening, not the fallback
    one_snap = [_FLAG_FIRST_OT[0], (5, 1, "Rushing Touchdown", 1, 15, 30, None, None, True), *_FLAG_FIRST_OT[3:]]
    periods = _ot_possession_periods(_ot_frame(one_snap + second))
    assert periods is not None and periods.to_list() == [5] * 6 + [6] * 4


def test_a_possession_opened_by_a_flag_is_no_evidence_of_a_misfiled_overtime():
    """Period 5 holds two possessions that open at the 25 and two that open with a flag: too few to re-count."""
    second = [
        (5, 2, "Field Goal Good", 1, 10, 25, None, None, True),
        (5, 1, "Penalty", 1, 10, 25, 1, 30, False),
        (5, 1, "Field Goal Missed", 1, 15, 30, None, None, False),
    ]
    assert _ot_possession_periods(_ot_frame(_FLAG_FIRST_OT + second)) is None


def test_a_possession_with_a_null_spot_is_no_evidence_of_a_misfiled_overtime():
    """Possessions A, B, B under period 5, A's first snap with no spot: two open at the 25, too few to re-count
    (a first down with no spot may open a possession, but it is no evidence the feed misfiles overtimes)."""
    plays = [
        (5, 1, "Rush", 1, 10, None, 2, 5, False),
        (5, 1, "Passing Touchdown", 2, 5, 5, None, None, True),
        (5, 1, "Extra Point Good", None, None, None, None, None, True),
        (5, 2, "Rush", 1, 10, 25, 2, 8, False),
        (5, 2, "Rushing Touchdown", 2, 8, 8, None, None, True),
        (5, 2, "Extra Point Good", None, None, None, None, None, True),
        (5, 2, "Rush", 1, 10, 25, 2, 8, False),
        (5, 2, "Rushing Touchdown", 2, 8, 8, None, None, True),
        (5, 2, "Extra Point Good", None, None, None, None, None, True),
    ]
    assert _ot_possession_periods(_ot_frame(plays)) is None
    # with A at the 25 the three openings re-count: B's second possession is the second overtime's
    at_25 = [(5, 1, "Rush", 1, 10, 25, 2, 5, False), *plays[1:]]
    periods = _ot_possession_periods(_ot_frame(at_25))
    assert periods is not None and periods.to_list() == [5] * 6 + [6] * 3
    # B's second possession with no spot is no evidence either
    b_null = [*at_25[:6], (5, 2, "Rush", 1, 10, None, 2, 8, False), *at_25[7:]]
    assert _ot_possession_periods(_ot_frame(b_null)) is None


def test_no_shootout_attempt_goes_before_the_seasons_first_shootout_period():
    """2024: the shootout starts in the third overtime (period 7). The feed numbers an eighth-period attempt, so its
    made attempt labeled 5 keeps that label while the count runs; it no longer sets the floor the other attempts
    are placed from, which put the third overtime's two misses in period 5."""
    tie = [
        (5, 1, "Rush", 1, 10, 25, 2, 5, False),
        (5, 1, "Passing Touchdown", 2, 5, 5, None, None, True),
        (5, 1, "Extra Point Good", None, None, None, None, None, True),
        (5, 2, "Rush", 1, 10, 25, 2, 8, False),
        (5, 2, "Rushing Touchdown", 2, 8, 8, None, None, True),
        (5, 2, "Extra Point Good", None, None, None, None, None, True),
        (5, 2, "Rush", 1, 10, 25, 2, 5, False),
        (5, 2, "Passing Touchdown", 2, 5, 5, None, None, True),
        (5, 2, "Two Point Pass", None, None, None, None, None, True),
        (5, 1, "Rush", 1, 10, 25, 2, 8, False),
        (5, 1, "Rushing Touchdown", 2, 8, 8, None, None, True),
        (5, 1, "Two Point Rush", None, None, None, None, None, True),
    ]
    shootout = [
        (5, 1, "Two-Point Conversion Missed", None, None, None, None, None, False),
        (5, 2, "Two-Point Conversion Missed", None, None, None, None, None, False),
        (8, 2, "Two Point Pass", None, None, None, None, None, True),
        (5, 1, "Two Point Rush", None, None, None, None, None, True),
    ]
    periods = _ot_possession_periods(_ot_frame(tie + shootout, season=2024))
    assert periods is not None and periods.to_list()[-4:] == [7, 7, 8, 8]
    # nor does a header that lists fewer overtimes than that
    capped = _ot_possession_periods(_ot_frame(tie + shootout, season=2024), overtimes=2)
    assert capped is not None and capped.to_list()[-4:] == [7, 7, 8, 8]


def test_captured_timeouts_are_not_replies():
    from tools.validation.cfb_overtime_possessions import _snaps

    audit = pl.read_csv(FIX / "wp_overtime" / "ot2_2022_2025.csv")
    for game in (401641021, 401752740):
        record = audit.filter(pl.col("game") == game).row(0, named=True)
        snaps = _snaps(_plays(game))
        for side in ("home", "away"):
            ids = snaps.filter(pl.col("start.pos_team.id") == record[side])["id"]
            assert record[f"{side}_opening_id"] == (ids[0] if len(ids) else None)


def test_independent_scoring_ledger_does_not_fill_a_missing_possession():
    from tools.validation.cfb_overtime_possessions import _scoring_ids

    audit = pl.read_csv(FIX / "wp_overtime" / "ot2_2022_2025.csv")
    for game in (401641021, 401628439, 401752740):
        row = audit.filter(pl.col("game") == game).row(0, named=True)
        ledger = _scoring_ids(_summary(game), {side: row[side] for side in ("home", "away")})
        assert ledger == {key: row[key] for key in ledger}

    missing = [
        (row[f"{side}_points"] > 0, bool(row[f"{side}_score_ids"]))
        for row in audit.iter_rows(named=True)
        for side in ("home", "away")
        if row[f"{side}_opening_id"] is None
    ]
    assert sorted(missing) == [(False, False)] * 11 + [(True, False)] + [(True, True)] * 8
