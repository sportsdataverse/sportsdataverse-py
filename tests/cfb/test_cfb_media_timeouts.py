"""Television breaks ESPN files as "Timeout <team>" (from 2023), against Fox's numbered timeouts."""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess, _media_timeout, _timeout_count_order
from sportsdataverse.validation import validate_game

FIX = Path(__file__).parent / "fixtures" / "media_timeouts"
ODDS = {"gameSpread": 2.5, "overUnder": 55.5, "homeFavorite": True, "gameSpreadAvailable": False}
# the captures have no spread; tests/cfb/test_cfb_pbp_offline.py::test_default_odds_warn asserts the warning
pytestmark = pytest.mark.filterwarnings(
    r"ignore:CFB game \d+\x3a no pregame spread is available \(odds_source='injected', gameSpreadAvailable=False\); "
    r"EPA/WP use spread 2\.5 / total 55\.5, which no market set\.:sportsdataverse.errors.DefaultOddsWarning"
)


def _processed(game_id: int, source: str = "espn", path: Path | None = None) -> pl.DataFrame:
    path = path or FIX / f"{game_id}.json.gz"
    raw = path.read_bytes()
    summary = json.loads(gzip.decompress(raw) if path.suffix == ".gz" else raw)
    game = CFBPlayProcess(game_id, join_participants=False, odds_override=ODDS)
    game.source = source
    game.espn_cfb_pbp(summary=summary)
    game.run_processing_pipeline()
    return game.plays_frame.sort("game_play_number")


def _charged(game_id: int, source: str = "espn") -> tuple[list[tuple[int, str]], int]:
    rows = _processed(game_id, source).filter(pl.col("type.text") == "Timeout")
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
    # one row too many (2nd, 10:15) and Fox's 4th-quarter 2:06 a second off; it was 11, six of them not Fox's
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


def test_a_timeout_is_counted_before_the_snap_it_was_called_ahead_of():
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
    assert _timeout_count_order(plays) == [0, 2, 1, 3]
    assert _timeout_count_order(plays[[0, 2, 1, 3]]) == [0, 1, 2, 3]
    # a foreign number can't carry it past a snap at an earlier clock, and older seasons keep the order
    assert _timeout_count_order(plays.with_columns(sequenceNumber=pl.Series(["163", "164", "20", "165"]))) == [
        0,
        2,
        1,
        3,
    ]
    assert _timeout_count_order(plays.with_columns(season=2024)) == [0, 1, 2, 3]


def test_the_late_row_keeps_its_place_and_the_snap_reads_the_timeout():
    """401856682: Ohio State stopped the clock at 1:30, and ESPN files that row after the snap it was called for."""
    plays = _processed(401856682, path=FIX.parent / "summary_401856682.json")
    rows = plays.filter(pl.col("id").is_between(401856682802, 401856682808), pl.col("type.text").is_not_null())
    assert rows.select("id", "start.awayTeamTimeouts", "end.awayTeamTimeouts").rows() == [
        (401856682802, 2, 2),
        (401856682806, 1, 1),
        (401856682808, 2, 1),
    ]


def test_another_feeds_timeouts_all_count():
    """CBS, Yahoo, Fox and the NCAA list breaks apart from timeouts, so the rule for ESPN's rows stays out."""
    espn, other = _charged(401520330), _charged(401520330, source="cbs")
    assert (len(espn[0]), espn[1]) == (7, 19)
    assert (len(other[0]), other[1]) == (10, 19)
    assert (1, "8:37") in other[0] and (1, "8:37") not in espn[0]


def test_two_late_timeouts_behind_one_snap_never_give_one_back():
    """401856766: both teams' timeouts are filed after the snap, which already shows both used."""
    plays = _processed(401856766, path=FIX.parent / "summary_401856766.json")
    counts = ["start.homeTeamTimeouts", "end.homeTeamTimeouts", "start.awayTeamTimeouts", "end.awayTeamTimeouts"]
    snap, first, second = (
        plays.filter(pl.col("id").is_in([401856766373, 401856766375, 401856766376])).select("type.text", *counts).rows()
    )
    assert first[0] == second[0] == "Timeout" and snap[0] != "Timeout"
    assert snap[1:] == (2, 2, 1, 1) and first[1:] == (3, 2, 1, 1) and second[1:] == (2, 2, 2, 1)
    assert validate_game(plays, "cfb", source="espn").ok


def test_a_timeout_that_shares_its_snaps_number_is_counted_first():
    """401754585: California called time at 0:35 and snapped a minute of real time later, "(00:34)", both number 168."""
    plays = _processed(401754585, path=FIX.parent / "summary_401754585_trimmed.json.gz")
    rows = plays.filter(pl.col("id").is_in([401754585748, 401754585750]))
    assert rows["type.text"].to_list()[1] == "Timeout" and rows["sequenceNumber"].n_unique() == 1
    assert rows.select("start.awayTeamTimeouts", "end.awayTeamTimeouts").rows() == [(1, 1), (2, 1)]
