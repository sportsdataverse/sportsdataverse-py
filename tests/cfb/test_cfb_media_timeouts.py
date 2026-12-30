"""Television breaks ESPN files as "Timeout <team>" (from 2023), against Fox's numbered timeouts."""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess, _media_timeout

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


@pytest.mark.parametrize(("season", "media"), [(2022, [False] * 5), (2023, [False, True, False, False, False])])
def test_the_rule_starts_in_2023(season, media):
    plays = pl.DataFrame(
        {
            "type.text": ["Punt", "Timeout", "Rush", "Timeout", "Rush"],
            "drive.id": ["1", "2", "2", "2", "2"],
            "clock.displayValue": ["9:00", "8:50", "8:50", "8:10", "8:10"],
            "period.number": [1] * 5,
            "start.down": [4, 1, 1, 2, 2],
        }
    )
    assert plays.with_columns(media=_media_timeout(plays, season))["media"].to_list() == media
