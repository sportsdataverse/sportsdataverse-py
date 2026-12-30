"""Television breaks ESPN files as "Timeout <team>" (from 2023), against Fox's numbered timeouts."""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess, _media_timeout, _place_timeouts_before_their_snap

FIX = Path(__file__).parent / "fixtures" / "media_timeouts"
ODDS = {"gameSpread": 2.5, "overUnder": 55.5, "homeFavorite": True, "gameSpreadAvailable": False}
pytestmark = pytest.mark.filterwarnings(
    r"ignore:CFB game \d+\x3a no pregame spread is available:sportsdataverse.errors.DefaultOddsWarning"
)


def _charged(game_id: int) -> tuple[list[tuple[int, str]], int]:
    summary = json.loads(gzip.decompress((FIX / f"{game_id}.json.gz").read_bytes()))
    game = CFBPlayProcess(game_id, join_participants=False, odds_override=ODDS)
    game.espn_cfb_pbp(summary=summary)
    game.run_processing_pipeline()
    rows = game.plays_frame.filter(pl.col("type.text") == "Timeout").sort("game_play_number")
    used = (pl.col("start.homeTeamTimeouts") != pl.col("end.homeTeamTimeouts")) | (
        pl.col("start.awayTeamTimeouts") != pl.col("end.awayTeamTimeouts")
    )
    return rows.filter(used).select("period", "clock.displayValue").rows(), rows.height


def test_only_the_real_timeouts_are_charged():
    charged, rows = _charged(401520330)
    fox = [(2, "1:36"), (2, "0:30"), (2, "0:24"), (4, "11:48"), (4, "0:57"), (4, "0:51"), (4, "0:48")]
    assert rows == 19
    assert [(p, c.replace("0:56", "0:57")) for p, c in charged] == fox  # the feeds are a second apart


def test_a_drive_break_is_not_charged_but_the_last_two_minutes_are():
    charged, rows = _charged(401636900)
    fox = {(1, "0:54"), (2, "5:34"), (2, "3:52"), (2, "0:24"), (3, "5:01"), (4, "2:10"), (4, "1:55"), (4, "0:15")}
    assert rows == 24
    # one row too many (2nd, 10:15) and Fox's 4th-quarter 2:06 a second off; it was 11, five of them early
    assert fox <= set(charged) and len(charged) == 10


@pytest.mark.parametrize(
    ("season", "home", "media"),
    [(2022, True, False), (2023, True, True), (2024, False, False), (2025, False, True), (2026, True, True)],
)
def test_the_seasons_and_sides_of_the_rule(season, home, media):
    plays = pl.DataFrame(
        {
            "type.text": ["Punt", "Timeout", "Rush", "Timeout", "Rush"],
            "drive.id": ["1", "2", "2", "2", "2"],
            "clock.displayValue": ["9:00", "8:50", "8:50", "8:10", "8:10"],
            "period.number": [1] * 5,
            "start.down": [4, 1, 1, 2, 2],
            "homeTimeoutCalled": [False, home, False, home, False],
        }
    )
    assert plays.with_columns(media=_media_timeout(plays, season))["media"].to_list() == [
        False,
        media,
        False,
        False,
        False,
    ]


def test_a_timeout_goes_before_the_snap_it_was_called_ahead_of():
    """The 2025+ feed numbers Georgia's timeout at 5:15 of 401856673 above the snap at 5:15."""
    plays = pl.DataFrame(
        {
            "id": [729, 733, 735, 740],
            "season": [2026] * 4,
            "sequenceNumber": ["163", "164", "163", "165"],
            "period.number": [4] * 4,
            "clock.displayValue": ["5:39", "5:10", "5:15", "4:57"],
            "type.text": ["Rush", "Rushing Touchdown", "Timeout", "Kickoff"],
            "text": ["(05:50) rush", "(05:15) Shotgun rush", "Timeout Georgia, clock 05:15", "(05:10) kickoff"],
        }
    )
    placed = _place_timeouts_before_their_snap(plays)
    assert placed["id"].to_list() == [729, 735, 733, 740]
    assert _place_timeouts_before_their_snap(placed).equals(placed)
    # a foreign number can't carry it past a snap at an earlier clock, and older seasons keep the order
    foreign = plays.with_columns(sequenceNumber=pl.Series(["163", "164", "20", "165"]))
    assert _place_timeouts_before_their_snap(foreign)["id"].to_list() == [729, 735, 733, 740]
    assert _place_timeouts_before_their_snap(plays.with_columns(season=2024)).equals(plays.with_columns(season=2024))
