"""Score margin by game and minute, on committed real captures (``tests/fixtures/bb_margin_minutes``, README there).

The oracles are ESPN's final scores and the NBA's own ``timeLeading`` from the live box scores of ``bb_game_flow``.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nba.nba_margin_minutes import MARGIN_MINUTES_SCHEMA, margin_minutes

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
PLAYS = pl.read_parquet(FIXTURES / "bb_margin_minutes" / "plays.parquet")
GAMES = pl.read_parquet(FIXTURES / "bb_margin_minutes" / "games.parquet")
#: The games whose plays don't add up to the final score (ESPN's gaps, see the README).
INCOMPLETE = {231221008, 240207014, 400588150, 401823872, 401832875}


def _wall(league: str) -> pl.DataFrame:
    mine = pl.col("league") == league
    return margin_minutes(PLAYS.filter(mine), league=league, schedule=GAMES.filter(mine))


WALL = pl.concat([_wall(lg) for lg in ("nba", "wnba", "mbb", "wbb")])


def _margins(game_id: int) -> list[str]:
    return WALL.filter(pl.col("game_id") == game_id)["margins"][0].split(",")


def test_every_game_has_a_row_with_one_margin_a_minute():
    assert WALL.schema == pl.Schema(MARGIN_MINUTES_SCHEMA)
    assert sorted(WALL["game_id"]) == sorted(GAMES["game_id"])
    for row in WALL.iter_rows(named=True):
        assert len(row["margins"].split(",")) == row["minutes"]


def test_the_last_margin_is_the_final_score():
    joined = WALL.join(GAMES, on="game_id", suffix="_final")
    off = joined.filter(
        (pl.col("home_score") != pl.col("home_score_final")) | (pl.col("away_score") != pl.col("away_score_final"))
    )
    assert set(off["game_id"]) == INCOMPLETE
    for row in joined.filter(~pl.col("game_id").is_in(INCOMPLETE)).iter_rows(named=True):
        assert int(row["margins"].split(",")[-1]) == row["home_score_final"] - row["away_score_final"]


def test_time_ahead_is_the_nbas_own():
    """Observed on the 12 games: every time leading within 0.05 seconds of the official one."""
    official = pl.read_parquet(FIXTURES / "bb_game_flow" / "nba_live_boxscore_flow_2026.parquet")
    checked = 0
    for row in WALL.join(GAMES.drop_nulls("nba_game_id"), on="game_id", suffix="_final").iter_rows(named=True):
        clocks = {}
        for side in official.filter(pl.col("game_id") == row["nba_game_id"]).iter_rows(named=True):
            minutes, seconds = side["time_leading"].removeprefix("PT").removesuffix("S").split("M")
            clocks[side["score"]] = int(minutes) * 60 + float(seconds)
        assert clocks[row["home_score"]] == pytest.approx(row["home_lead_seconds"], abs=0.05)
        assert clocks[row["away_score"]] == pytest.approx(row["away_lead_seconds"], abs=0.05)
        checked += 1
    assert checked == 12


def test_overtimes_and_halves():
    minutes = dict(WALL.select("game_id", "minutes").iter_rows())
    assert minutes[401809242] == 53
    assert minutes[401857031] == 60
    assert minutes[240620001] == 50  # two 20-minute halves and two overtimes
    assert _margins(240620001)[39] == "0"  # level after 40 minutes
    assert _margins(401857031)[39:] and [_margins(401857031)[m - 1] for m in (40, 45, 50, 55)] == ["0"] * 4


def test_rows_without_a_score_and_plays_that_stop_early():
    margins = _margins(231221008)
    assert len(margins) == 48  # the plays hold the start of an overtime nobody played
    assert margins[36] == "18"  # a 0-0 row in that minute is no score
    assert _margins(240207014)[45:] == ["-15", "-14", ""]  # no plays in the last minute, so no margin is claimed


def test_bad_input():
    with pytest.raises(ValueError, match="league must be one of"):
        margin_minutes(PLAYS, league="nfl")
    with pytest.raises(KeyError, match="clock_display_value"):
        margin_minutes(PLAYS.drop("clock_display_value"), league="nba")
    empty = margin_minutes(PLAYS.head(0), league="nba")
    assert empty.height == 0
    assert empty.schema == pl.Schema(MARGIN_MINUTES_SCHEMA)
