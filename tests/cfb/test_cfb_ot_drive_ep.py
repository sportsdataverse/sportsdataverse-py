"""Overtime expected points from the overtime drive model, in the ESPN processor (offline, committed payloads).

Overtime has no clock, so ``ep_model`` read every overtime snap as the last snap of a half (about 1.6 at
1st and 10 from the 25). ``cfb_wp_overtime.ot_drive_ep`` values the possession instead: P(touchdown) x 7
plus P(field goal) x 3 from the drive model the overtime WP already rolls (4.67 at 1st and 10 from the 25).
The NCAA path (``add_ep_wp``) is pinned in ``test_cfb_ncaa_ep_wp.py``.
"""

from __future__ import annotations

import gzip
import json
import warnings
from functools import lru_cache
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import (
    CFBPlayProcess,
    _ot_drive_ep_on,
    _penalty_typed_try,
    _resolve_vendor_snap_types,
)
from sportsdataverse.cfb.cfb_wp_overtime import _drive_probs, ot_drive_ep, ot_drive_rows

FIX = Path(__file__).parent / "fixtures"
EP_25 = 4.669  # 1st and 10 from the 25


def test_drive_ep_is_seven_per_touchdown_and_three_per_field_goal():
    p = _drive_probs([25, 3], [1, 3], [10, 3])
    assert ot_drive_ep([25, 3], [1, 3], [10, 3]) == pytest.approx(7 * p[:, 0] + 3 * p[:, 1])
    assert ot_drive_ep([25], [1], [10])[0] == pytest.approx(EP_25, abs=0.001)
    assert np.isnan(ot_drive_ep([np.nan], [1], [10])[0])  # no yards to goal, no value


def test_drive_ep_fills_a_missing_down_and_distance_and_reads_zero_to_go_as_goal():
    # a missing down is 1st, a missing distance 10 (or goal to go); ESPN's "2nd & 0" end state inside
    # the 10 (252812711: "2nd & 0 at the 6") is goal to go, not 1 to go
    filled = ot_drive_ep([25, 6, 6, 8], [np.nan, 1, 2, 2], [np.nan, np.nan, 0, 0])
    assert filled == pytest.approx(ot_drive_ep([25, 6, 6, 8], [1, 1, 2, 2], [10, 6, 6, 8]))
    # outside the 10, "& 0" is & 10, not & 1 (400869264's 1st & 0 at the 25 read 5.377)
    assert ot_drive_ep([30], [2], [0])[0] == pytest.approx(ot_drive_ep([30], [2], [10])[0])
    assert ot_drive_ep([25], [1], [0])[0] == pytest.approx(EP_25, abs=0.001)


def test_drive_ep_falls_with_the_yards_and_holds_past_midfield():
    # the fit's curve turns back up past midfield (5.2 at the own 1 unheld), where no real snap is
    ep = ot_drive_ep([10, 25, 40, 50, 75, 99], [1] * 6, [10] * 6)
    assert list(ep[:4]) == sorted(ep[:4], reverse=True)
    assert ep[3] == ep[4] == ep[5] < ep[1]


@pytest.mark.parametrize(
    ("season", "period", "drive"),
    [
        (2024, 4, False),  # regulation
        (2024, 5, True),
        (2024, 6, True),
        (2024, 7, False),  # 2021+: the third overtime is a two-point shootout
        (2020, 8, True),  # 2019-20: possessions through the fourth overtime
        (2020, 9, False),
        (2018, 9, True),  # no shootout before 2019
        (None, 5, False),  # no season, no era: not called a drive
    ],
)
def test_drive_rows_are_the_possession_periods(season, period, drive):
    out = pl.DataFrame(
        {"period": [period], "season": [season]}, schema={"period": pl.Int64, "season": pl.Int64}
    ).select(ot_drive_rows(pl.col("period"), pl.col("season")))
    assert out.item() is drive


@lru_cache(maxsize=None)
def _game(name: str) -> pl.DataFrame:
    """A committed ESPN summary through the full pipeline (offline)."""
    path = FIX / name
    with gzip.open(path, "rt", encoding="utf-8") if path.suffix == ".gz" else path.open(encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = CFBPlayProcess(gameId=int(path.name.split("_")[1].split(".")[0]), join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return proc.plays_frame


def _ot(name: str) -> pl.DataFrame:
    """The game's overtime rows."""
    return _game(name).filter(pl.col("period") >= 5)


def test_regulation_rows_keep_the_float32_ep_arithmetic():
    # the override must not widen the EP model's float32 output: regulation EPA would then be
    # computed in float64 and move by up to 3e-7 against a run without overtime (29 of 169 rows here)
    epa = _game("summary_401524025_trimmed.json.gz").filter(pl.col("period") <= 4)["EPA"].drop_nulls()
    assert epa.len() > 100
    assert (epa.cast(pl.Float32).cast(pl.Float64) == epa).all()


def _row(name: str, text: str, ytg: int | None = None) -> dict:
    rows = _ot(name).filter(pl.col("text").str.starts_with(text))
    if ytg is not None:
        rows = rows.filter(pl.col("start.yardsToEndzone") == ytg)
    assert rows.height == 1, text
    return rows.row(0, named=True)


def _drive(row: dict, side: str = "start") -> float:
    return float(ot_drive_ep([row[f"{side}.yardsToEndzone"]], [row[f"{side}.down"]], [row[f"{side}.distance"]])[0])


def test_overtime_touchdown_from_the_25_is_worth_seven_less_the_drive():
    # 401524025 (2023): Arizona's first overtime snap, a 25-yard touchdown with the kick on the row
    td = _row("summary_401524025_trimmed.json.gz", "Jacob Cowing 25 Yd pass")
    assert (td["start.down"], td["start.distance"], td["start.yardsToEndzone"]) == (1, 10, 25)
    assert td["EP_start"] == pytest.approx(EP_25, abs=0.001)
    assert td["EP_end"] == 7.0
    assert td["EPA"] == pytest.approx(7 - EP_25, abs=0.001)


def test_overtime_snap_the_offense_keeps_ends_at_the_next_snaps_drive_value():
    # every overtime snap of 401524025 whose next row is the same team's snap in the same period
    f = _ot("summary_401524025_trimmed.json.gz").with_columns(
        nxt_team=pl.col("start.pos_team.id").shift(-1),
        nxt_period=pl.col("period").shift(-1),
        nxt_ep=pl.col("EP_start").shift(-1),
    )
    kept = f.filter(
        (pl.col("nxt_team") == pl.col("start.pos_team.id"))
        & (pl.col("nxt_period") == pl.col("period"))
        & (pl.col("scoringPlay") == False)
        & pl.col("start.down").is_between(1, 4)
    )
    assert kept.height >= 2
    for row in kept.iter_rows(named=True):
        assert row["EP_start"] == pytest.approx(_drive(row), abs=1e-6)
        assert row["EP_end"] == pytest.approx(_drive(row, "end"), abs=1e-6)
        assert row["EP_end"] == pytest.approx(row["nxt_ep"], abs=1e-6)


@pytest.mark.parametrize(
    ("name", "text"),
    [
        # an interception on the second overtime's first snap (2025)
        ("summary_401752854_trimmed.json.gz", "Drew Allar pass intercepted"),
        # a fourth down short of the line (downs_turnover)
        ("summary_401866418_trimmed.json.gz", "No Huddle-Shotgun #12 C.Creel rush middle for 1 yard"),
        # a missed field goal (2019)
        ("summary_401112489_trimmed.json.gz", "Brian Johnson 41 yd FG MISSED"),
    ],
)
def test_overtime_possession_lost_without_points_ends_at_zero(name, text):
    row = _row(name, text)
    assert row["EP_start"] == pytest.approx(_drive(row), abs=1e-6)
    assert row["EP_end"] == 0.0
    assert row["EPA"] == pytest.approx(-row["EP_start"], abs=1e-6)


def test_overtime_possession_starts_without_a_gap_to_the_last_one():
    # 400869264 (2017): the first snap of a possession whose text carries a penalty folded the
    # gap to the last possession's end into its EPA (+3.87); a new possession starts from the 25
    row = _row("summary_400869264_trimmed.json.gz", "Stedman Mayberry run for no gain", ytg=25)
    assert row["penalty_in_text"] and row["lag_change_of_pos_team"]
    assert row["EP_between"] == 0.0
    assert row["EPA"] == pytest.approx(row["EP_end"] - row["EP_start"], abs=1e-6)


def test_overtime_possession_start_with_no_down_or_distance_is_first_and_ten():
    # 213070145 (2001, seven overtimes): ESPN leaves the down and distance off five possession starts
    # at the 25; the EP model's fallback (1.93) put them on another scale from their end (about 5.1)
    starts = _ot("ot_timeouts/summary_213070145_trimmed.json.gz").filter(pl.col("start.down").is_null())
    assert starts.height == 5 and starts["start.yardsToEndzone"].to_list() == [25] * 5
    assert starts["EP_start"].to_list() == pytest.approx([EP_25] * 5, abs=0.001)
    assert starts["EPA"].abs().max() < 2


def test_overtime_row_with_no_yards_to_goal_keeps_the_model():
    frame = pl.DataFrame(
        {"period": [5, 5], "season": [2024] * 2, "y": [None, 25], "d": [1, 1], "dist": [10, 10]},
        schema_overrides={"y": pl.Int64},
    )
    out = _ot_drive_ep_on(frame, ("y", "d", "dist"), np.array([1.5, 1.5]))
    assert out == pytest.approx([1.5, EP_25], abs=0.001)


def test_overtime_goal_to_go_end_takes_the_next_snaps_value():
    # 252812711 (2007): "Trovon Riley rush for 3 yards to the" 6 ends "2nd & 0"; ESPN's next snap is
    # 2nd and goal from the 6. Read as 1 to go the end was 5.70 against the next snap's 5.26
    row = _row("ot_timeouts/summary_252812711_trimmed.json.gz", "Trovon Riley rush for 3 yards")
    assert (row["end.down"], row["end.distance"], row["end.yardsToEndzone"]) == (2, 0, 6)
    assert row["EP_end"] == pytest.approx(ot_drive_ep([6], [2], [6])[0], abs=1e-6)
    assert row["EP_end"] == pytest.approx(5.2616, abs=0.001)


@pytest.mark.parametrize(
    ("period", "prev", "text", "pinned"),
    [
        (5, "Passing Touchdown", "J.Smith pass attempt failed, PENALTY X offside", True),
        (9, "Passing Touchdown", "J.Smith pass attempt failed, PENALTY X offside", True),  # shootout period
        (5, "Rushing Touchdown", "TWO-POINT CONVERSION ATTEMPT, J.Smith pass failed, PENALTY X holding", True),
        (4, "Passing Touchdown", "J.Smith pass attempt failed, PENALTY X offside", False),  # regulation
        (5, "Rush", "J.Smith pass attempt failed, PENALTY X offside", False),  # no touchdown before it
        (5, "Passing Touchdown", "PENALTY X holding on the conversion try", False),  # names no attempt
    ],
)
def test_penalty_typed_try_is_an_overtime_penalty_after_a_touchdown_naming_the_attempt(period, prev, text, pinned):
    frame = pl.DataFrame(
        {
            "period": [period] * 3,
            "season": [2020] * 3,
            "type.text": [prev, "Timeout", "Penalty"],
            "text": ["TD", "Timeout", text],
        }
    )
    assert frame.select(_penalty_typed_try()).to_series().to_list() == [False, False, pinned]


def test_overtime_try_typed_penalty_is_pinned_as_a_try():
    # 400869817 (2017): the touchdown row already books the failed two ("(Two-Point Run Conversion
    # Failed)", 6); the try ESPN re-filed as "Penalty" read as 1st and 3 at the 3 (EP 5.97, EPA -5.97)
    row = _row("summary_400869817.json", "Fourcade, Chase pass attempt failed")
    assert row["type.text"] == "Penalty"
    assert (row["EP_start"], row["EP_end"], row["EPA"]) == pytest.approx((0.92, 0.92, 0.0), abs=1e-6)


def test_overtime_penalty_counterfactual_takes_the_drive_model():
    # 400869264 (2017): the possession's first snap carries an accepted penalty and stands; its
    # counterfactual end (the play's own "1ST down" at the 25) was the clockless model (0.96), so
    # EPA_penalty_direct read +4.28; it is the drive model's 1st and 10 from the 25
    row = _row("summary_400869264_trimmed.json.gz", "Stedman Mayberry run for no gain", ytg=25)
    assert row["penalty_cf_yardsToEndzone"] == 25
    assert row["EP_penalty_cf"] == pytest.approx(EP_25, abs=0.001)
    assert row["EPA_penalty_direct"] == pytest.approx(row["EP_end"] - row["EP_penalty_cf"], abs=1e-6)
    assert abs(row["EPA_penalty_direct"]) < 1


def test_a_blocked_field_goal_espn_types_kickoff_is_valued_as_the_snap_it_was():
    # 401866418785: a kickoff's teams and expected points gave the block +4.29 EPA
    row = _row("summary_401866418_trimmed.json.gz", "#47 W.Hryszko field goal attempt from 42 yards")
    assert row["type.text"] == "Blocked Field Goal"
    assert row["start.pos_team.id"] == 195  # Ohio, the kicking team
    assert row["EP_start"] == pytest.approx(_drive(row), abs=1e-6)
    assert row["EPA"] < -2


@pytest.mark.parametrize(
    ("text", "was", "now"),
    [
        # 313090197139, 401779841230, 401856783430, 401864520414, 273330097212, 401862809427, 401778319767
        ("Quinn Sharp 29 yard field goal GOOD.", "Kickoff", "Field Goal Good"),
        (
            "(11:41) #99 J.Zirkel field goal attempt from 22 yards NO GOOD blocked by #90 A.Smith",
            "Kickoff",
            "Blocked Field Goal",
        ),
        (
            "(00:04) #48 S.Harrington field goal attempt from 63 yards NO GOOD (H: #49 W.Karoll), clock 00:00 "
            "#12 J.Legree return 34 yards to the OSU34",
            "Kickoff",
            "Field Goal Missed",
        ),
        (
            "(00:03) #84 J.McFadden field goal attempt from 57 yards NO GOOD, clock 00:00 #18 J.Williams return "
            "100 yards to the NEV00 TOUCHDOWN",
            "Kickoff Return Touchdown",
            "Field Goal Missed",
        ),
        ("Corey Goettsche punt for 37 yards.", "Kickoff", "Punt"),
        (
            "No Huddle-Shotgun #10 C.Veltkamp pass intercepted by #10 K.Condoll at RIC10 broken up by #13 T.May "
            "#10 K.Condoll return 0 yards to the RIC10 lateral to #3 K.Akui for 12 yards gain to the RIC22",
            "Kickoff",
            "Interception Return",
        ),
        (
            "(11:06) Shotgun #10 H.King pass complete short left to #85 J.Allen caught at BYU15, for 4 yards loss to "
            "the BYU15 fumbled by #85 J.Allen at BYU15 forced by #5 N.Taumoepeau recovered by BYU at BYU15",
            "Kickoff",
            "Fumble Recovery (Opponent)",
        ),
        ("Joe Smith on-side kick recovered by UTAH at the ARIZ 45", "Kickoff", "Kickoff"),
        ("Joe Smith kickoff for 60 yards after the field goal was good.", "Kickoff", "Kickoff"),
        ("Joe Smith 30 yard field goal MISSED.", "Penalty", "Penalty"),
    ],
)
def test_a_snap_typed_kickoff_takes_its_texts_type(text, was, now):
    keys = ("team.id", "down", "distance", "yardLine", "yardsToEndzone")
    ends = {f"{side}.{key}": [n] for n, side in enumerate(("start", "end")) for key in keys}  # the ball changed hands
    frame = pl.DataFrame({"type.text": [was], "text": [text], "period.number": [2], "half": [1], **ends})
    assert _resolve_vendor_snap_types(frame)["type.text"].to_list() == [now]


def _snaps(*rows: dict) -> pl.DataFrame:
    keys = ("team.id", "down", "distance", "yardLine", "yardsToEndzone")
    blank = {f"{side}.{key}": 1 for side in ("start", "end") for key in keys}
    return pl.DataFrame([{**blank, "period.number": 2, "half": 1, **row} for row in rows])


def test_a_completion_typed_kickoff_is_no_lost_fumble_when_the_offense_keeps_the_ball():
    text = "#10 H.King pass complete short left to #85 J.Allen fumbled by #85 J.Allen recovered by GT"
    out = _resolve_vendor_snap_types(_snaps({"type.text": "Kickoff", "text": text}))
    assert out["type.text"].to_list() == ["Kickoff"]


def test_a_kickoff_that_repeats_the_last_plays_text_stays_a_kickoff():
    # 292832633110: a real kickoff from the 30, filed with the field goal's text
    text = "Daniel Lincoln 30 yard field goal GOOD."
    out = _resolve_vendor_snap_types(
        _snaps({"type.text": "Field Goal Good", "text": text}, {"type.text": "Kickoff", "text": text, "start.down": -1})
    )
    assert out["type.text"].to_list() == ["Field Goal Good", "Kickoff"]
    assert out["start.down"].to_list() == [1, -1]


def test_a_field_goal_typed_kickoff_with_no_down_starts_where_the_last_play_ended():
    # 313090197139: a 29-yard field goal filed at the next kickoff's spot, 70 yards out
    out = _resolve_vendor_snap_types(
        _snaps(
            {
                "type.text": "Pass Incompletion",
                "text": "Brandon Weeden pass incomplete to Team",
                "end.down": 4,
                "end.distance": 7,
                "end.yardLine": 88,
                "end.yardsToEndzone": 12,
            },
            {"type.text": "Timeout", "text": "Timeout OKLAHOMA ST", "end.down": 0},
            {
                "type.text": "Kickoff",
                "text": "Quinn Sharp 29 yard field goal GOOD.",
                "start.down": -1,
                "start.distance": -1,
                "start.yardsToEndzone": 70,
            },
        )
    )
    assert out.select(pl.col("^start\\.(down|distance|yardLine|yardsToEndzone)$")).row(2) == (4, 7, 88, 12)


@pytest.mark.parametrize(
    "row",
    [
        # a down of its own (2025-26), another team's snap before it, and a real kickoff typed for its fumble
        {"type.text": "Kickoff", "text": "Quinn Sharp 29 yard field goal GOOD.", "start.down": 3},
        {"type.text": "Kickoff", "text": "Quinn Sharp 29 yard field goal GOOD.", "start.down": -1, "start.team.id": 2},
        {
            "type.text": "Fumble Recovery (Opponent)",
            "text": "#26 B.Vorosmarty kickoff 57 yards to the NIU08 #24 E.Porter return fumbled by #24 E.Porter",
            "start.down": -1,
        },
    ],
)
def test_other_retyped_rows_keep_their_own_start(row):
    before = {"type.text": "Rush", "text": "Joe Smith rush for no gain", "end.down": 4}
    out = _resolve_vendor_snap_types(_snaps(before, row))
    assert out["type.text"][1] != row["type.text"]
    assert out["start.down"][1] == row["start.down"]
