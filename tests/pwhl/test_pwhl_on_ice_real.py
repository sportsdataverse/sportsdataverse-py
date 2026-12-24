"""PWHL skater and line tables against the league's own box scores, five real 2025 games.

``skater_box_2025_slice.parquet`` is the published box score of games 105 to 109. Game 107 was won in overtime, and
the feed never closed the shifts of the group on the ice for the winner, nor of three groups that opened a period.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.pwhl import pwhl_line_games, pwhl_skater_games
from sportsdataverse.pwhl._impact_contract import adapt_pwhl_impact_inputs

FIX = Path(__file__).parent.parent / "fixtures" / "pwhl_player_impact"
OT_GAME = 107


@pytest.fixture(scope="module")
def pbp() -> pl.DataFrame:
    return pl.read_parquet(FIX / "play_by_play_2025_slice.parquet")


@pytest.fixture(scope="module")
def shifts() -> pl.DataFrame:
    return pl.read_parquet(FIX / "shifts_2025_slice.parquet")


@pytest.fixture(scope="module")
def box() -> pl.DataFrame:
    clock = pl.col("toi").str.split(":")
    return pl.read_parquet(FIX / "skater_box_2025_slice.parquet").with_columns(
        pl.col("player_id").cast(pl.Int64),
        seconds=clock.list.get(0).cast(pl.Int64) * 60 + clock.list.get(1).cast(pl.Int64),
    )


@pytest.fixture(scope="module")
def games(pbp: pl.DataFrame, shifts: pl.DataFrame, box: pl.DataFrame) -> pl.DataFrame:
    return pwhl_skater_games(pbp, shifts, positions=box.select("player_id", "position").unique())


@pytest.fixture(scope="module")
def both(games: pl.DataFrame, box: pl.DataFrame) -> pl.DataFrame:
    out = games.filter(pl.col("situation") == "all").join(box, on=["game_id", "player_id"], suffix="_box")
    assert out.height == box.filter(pl.col("seconds") > 0).height > 150
    return out


@pytest.mark.parametrize(
    ("ours", "theirs"),
    [
        ("goals", "goals_box"),
        ("shots_on_goal", "shots"),
        ("hits", "hits_box"),
        ("blocks", "blocked_shots"),
        ("penalty_minutes", "penalty_minutes_box"),
        ("faceoffs_won", "faceoff_wins"),
        ("faceoffs_lost", "faceoff_losses"),
    ],
)
def test_counts_equal_the_box_score(both: pl.DataFrame, ours: str, theirs: str) -> None:
    assert (both[ours] - both[theirs]).abs().sum() == 0
    assert both[ours].sum() > 0


def test_assists_equal_the_box_score(both: pl.DataFrame) -> None:
    assert (both["primary_assists"] + both["secondary_assists"] - both["assists"]).abs().sum() == 0


# Seconds the league's box score leaves out, by game: it counts a shift the feed never closed as 0:00.
#   105, second period: the home group that opened it left at 37, 40, 56, 59 and 61 s, when five others came on.
#   105, player 76: also on from 1077 s of the third, with a play at 1102.
#   107: the group on the ice for the overtime winner, 19 s into its shift.
#   108, third period: both groups that opened it, until the next five came on at 38 s.
#   108, players 61 and 88: also on from 533 and 531 s of the third, with a play at 540.
UNCOUNTED = {
    105: {67: 37, 71: 40, 73: 56, 76: 59 + 25, 86: 61},
    107: dict.fromkeys((20, 21, 24, 34, 44, 205), 19),
    108: dict.fromkeys((56, 60, 63, 67, 71, 75, 161, 209), 38) | {61: 38 + 7, 88: 38 + 9},
}


def test_ice_time_is_the_box_score_plus_the_shifts_it_leaves_out(both: pl.DataFrame) -> None:
    over: dict[int, dict[int, int]] = {}
    for game, player, ours, theirs in both.select("game_id", "player_id", "ice_time", "seconds").rows():
        if ours != theirs:
            over.setdefault(game, {})[player] = ours - theirs
    assert over == UNCOUNTED


def test_most_open_shifts_are_not_ice_time(pbp: pl.DataFrame, shifts: pl.DataFrame) -> None:
    """Of the slice's 41 shifts with no end, 24 are kept: 15 that open a period, 3 with a play in them, 6 in overtime."""
    _, chart = adapt_pwhl_impact_inputs(pbp, shifts)
    _, closed = adapt_pwhl_impact_inputs(pbp, shifts.filter(pl.col("end_s").is_not_null()))

    def shifts_begun(frame: pl.DataFrame) -> int:
        return frame.filter(pl.col("ids_on") != "")["ids_on"].str.split(", ").list.len().sum()

    assert shifts.filter(pl.col("end_s").is_null()).height == 41
    assert shifts_begun(chart) - shifts_begun(closed) == 24


def test_lines_hold_no_more_than_their_players(pbp, shifts, box, games) -> None:
    lines = pwhl_line_games(pbp, shifts, box.select("player_id", "position").unique())
    assert set(lines["line_type"]) == {"line", "pair"}
    per = (
        lines.with_columns(player_id=pl.col("unit_ids").str.split("-"))
        .explode("player_id", empty_as_null=True)
        .with_columns(pl.col("player_id").cast(pl.Int64))
        .group_by("game_id", "player_id")
        .agg(pl.col("ice_time").sum())
    )
    five = games.filter(pl.col("situation") == "5v5").select("game_id", "player_id", "ice_time")
    j = per.join(five, on=["game_id", "player_id"], suffix="_5v5")
    assert j.height == per.height and (j["ice_time"] <= j["ice_time_5v5"]).all()
