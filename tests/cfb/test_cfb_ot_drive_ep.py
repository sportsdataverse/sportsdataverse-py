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

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from sportsdataverse.cfb.cfb_wp_overtime import _drive_probs, ot_drive_ep, ot_drive_rows

FIX = Path(__file__).parent / "fixtures"
EP_25 = 4.669  # 1st and 10 from the 25


def test_drive_ep_is_seven_per_touchdown_and_three_per_field_goal():
    p = _drive_probs([25, 3], [1, 3], [10, 3])
    assert ot_drive_ep([25, 3], [1, 3], [10, 3]) == pytest.approx(7 * p[:, 0] + 3 * p[:, 1])
    assert ot_drive_ep([25], [1], [10])[0] == pytest.approx(EP_25, abs=0.001)
    assert np.isnan(ot_drive_ep([25], [1], [np.nan])[0])  # no state, no value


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
    ],
)
def test_drive_rows_are_the_possession_periods(season, period, drive):
    out = pl.DataFrame({"period": [period], "season": [season]}).select(
        ot_drive_rows(pl.col("period"), pl.col("season"))
    )
    assert out.item() is drive


@lru_cache(maxsize=None)
def _ot(name: str) -> pl.DataFrame:
    """A committed ESPN summary through the full pipeline (offline); its overtime rows."""
    path = FIX / name
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = CFBPlayProcess(gameId=int(path.name.split("_")[1]), join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return proc.plays_frame.filter(pl.col("period") >= 5)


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


def test_overtime_row_with_no_state_keeps_a_value():
    # 213070145 (2001, seven overtimes): ESPN leaves the down and distance off five possession starts
    f = _ot("ot_timeouts/summary_213070145_trimmed.json.gz")
    assert f.filter(pl.col("start.down").is_null()).height == 5
    assert f.select(pl.col("EP_start", "EP_end").is_nan().any()).row(0) == (False, False)


def test_shootout_period_keeps_the_try_values():
    # 401112489 (2019, six overtimes): the fifth and sixth overtimes are two-point shootout attempts
    f = _ot("summary_401112489_trimmed.json.gz").filter(pl.col("period") >= 9)
    assert f.height and f["EP_start"].to_list() == [0.92] * f.height
