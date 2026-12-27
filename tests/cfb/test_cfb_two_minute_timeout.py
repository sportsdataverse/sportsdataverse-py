"""The automatic two-minute timeout of the second and fourth quarters (from 2024) charges neither team.

ESPN logs it as an ordinary "Timeout <team>" row. In the published play-by-play the second and fourth quarters
hold, exactly at 2:00, 12 timeout rows in 2023 (903 games) and 904, 814 and 1,183 in 2024 to 2026 (946, 956 and
948 games); 896 of the 904 in 2024 are under the home team.

Real captures: 401628455 (2024 season), 401856682 and 401858426 (2026) and 401628334 (2024, where ESPN logged no
such row).
"""

from __future__ import annotations

import functools
import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb import CFBPlayProcess
from sportsdataverse.cfb.cfb_pbp import _team_timeout_windows

FIX = Path(__file__).parent / "fixtures"


@functools.cache
def _run(game_id: int) -> CFBPlayProcess:
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    capture = FIX / f"summary_{game_id}.json"
    payload = (
        capture.read_bytes()
        if capture.exists()
        else gzip.decompress((FIX / f"summary_{game_id}_trimmed.json.gz").read_bytes())
    )
    proc.espn_cfb_pbp(summary=json.loads(payload))
    proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return proc


# Processing a default-odds capture warns DefaultOddsWarning incidentally;
# tests/cfb/test_cfb_pbp_offline.py::test_default_odds_warn asserts it.
@pytest.mark.filterwarnings(
    "ignore:CFB game [0-9]+.*no pregame spread is available:sportsdataverse.errors.DefaultOddsWarning"
)
@pytest.mark.parametrize(
    ("game_id", "rows"),
    [
        (401628455, [401628455102984301, 401628455104979901]),  # 1:56 (a play ran through 2:00) and 2:00
        (401856682, [401856682315, 401856682799]),
        (401858426, [401858426368, 401858426740]),  # one under each team
    ],
)
def test_the_two_minute_timeout_charges_nobody(game_id: int, rows: list[int]) -> None:
    proc = _run(game_id)
    got = proc.plays_frame.filter(pl.col("id").is_in(rows))
    assert got.height == 2
    for r in got.iter_rows(named=True):
        assert (r["homeTimeoutCalled"], r["awayTimeoutCalled"]) == (False, False)
        for side in ("home", "away"):
            assert r[f"start.{side}TeamTimeouts"] == r[f"end.{side}TeamTimeouts"]
    charged = {i for team in proc.json["timeouts"].values() for ids in team.values() for i in ids}
    assert not charged & set(rows)


@pytest.mark.filterwarnings(
    "ignore:CFB game [0-9]+.*no pregame spread is available:sportsdataverse.errors.DefaultOddsWarning"
)
def test_a_real_third_timeout_after_it_counts_again() -> None:
    """Texas's last timeout of 401856682 was dropped: the two-minute row had used up its third."""
    assert _run(401856682).json["timeouts"][251]["2"] == [401856682479, 401856682733, 401856682847]


@pytest.mark.filterwarnings(
    "ignore:CFB game [0-9]+.*no pregame spread is available:sportsdataverse.errors.DefaultOddsWarning"
)
def test_no_logged_row_no_change() -> None:
    assert _run(401628334).json["timeouts"][30]["2"] == [401628334104907401, 401628334104915401]


@pytest.mark.filterwarnings(
    "ignore:CFB game [0-9]+.*no pregame spread is available:sportsdataverse.errors.DefaultOddsWarning"
)
@pytest.mark.parametrize(
    ("game", "timeout"),
    [
        (272650152, 272650152096),  # before the 2024 rule, NC State at 2:00
        (401856682, 401856682320),  # Texas at 1:54, after Ohio State's automatic row
        (401856742, 401856742310),  # snap at 1:58 before the Mississippi State timeout at 1:55
        (401856742, 401856742717),  # same game, fourth quarter snap at 1:59
        (401756930, 401756930760),  # Baylor at 1:51, after an unnamed row at 2:00
        (401677087, 401677087104984801),  # San José State at 1:51, after a rush at 1:56
    ],
)
def test_a_real_team_timeout_is_still_charged(game, timeout):
    row = _run(game).plays_frame.filter(pl.col("id") == timeout).row(0, named=True)
    assert row["homeTimeoutCalled"] != row["awayTimeoutCalled"]
    side = "home" if row["homeTimeoutCalled"] else "away"
    assert row[f"start.{side}TeamTimeouts"] == row[f"end.{side}TeamTimeouts"] + 1


@pytest.mark.parametrize(
    ("game", "side", "charged"),
    [
        ("401856759", "away", [401856759729]),  # Florida after 243 seconds
        ("401862776", "away", [401862776789]),  # UAB after 204 seconds
        ("401866408", "home", []),  # same Eastern Michigan record again after 12 seconds
    ],
)
def test_team_can_call_timeout_after_identically_named_break(game, side, charged):
    pair = json.loads((FIX / "timeout_pairs.json").read_bytes())[game]
    plays = pl.DataFrame(pair["plays"])
    init = pair["init"]
    timed, timeouts = _team_timeout_windows(plays, pair["season"], init)
    assert timeouts[init[f"{side}TeamId"]]["2"] == charged
    assert timed[f"end.{side}TeamTimeouts"].to_list() == [3, 3 - len(charged)]
    # Without elapsed-time evidence, keep the original repeat guard.
    _, unknown = _team_timeout_windows(plays.drop("wallclock"), pair["season"], init)
    assert unknown[init[f"{side}TeamId"]]["2"] == []
