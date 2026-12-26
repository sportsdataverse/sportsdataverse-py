"""An NBA game in two 20-minute halves (the Rising Stars exhibition), on its real published rows.

``tests/fixtures/nba_two_half_game`` holds game 0031300002 (README there). Each half is 1,200 seconds;
twice the NBA's 12-minute quarter gave every starter of a half four minutes that were never played.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl

from sportsdataverse._common.game_impact import game_player_impact
from sportsdataverse._common.game_stints import game_stints
from sportsdataverse.nba.nba_game_flow import nba_score_rows
from sportsdataverse.nba.nba_game_impact import nba_impact_rows
from sportsdataverse.nba.nba_game_stints import nba_stint_rows
from sportsdataverse.nba.nba_team_season_rates import nba_possession_rate_rows

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "nba_two_half_game"
GAME_SECONDS = 2400
PLAYER = pl.Int64()


def _read(name: str) -> pl.DataFrame:
    return pl.read_parquet(FIX / f"{name}.parquet")


def _inputs() -> tuple[pl.DataFrame, ...]:
    return _read("pbp"), _read("lineups"), _read("possessions"), _read("schedule")


def test_the_game_is_two_twenty_minute_halves() -> None:
    clock = _read("pbp").group_by("period").agg(pl.col("seconds_remaining").max()).sort("period")
    assert clock.rows() == [(1, 1200.0), (2, 1200.0)]


def test_stint_seconds_add_up_to_forty_minutes_of_five_players() -> None:
    stints = game_stints(nba_stint_rows(*_inputs(), league_id="00"), player_dtype=PLAYER)
    team = stints.group_by("team_id").agg(pl.col("seconds").sum())
    assert team.height == 2
    assert team["seconds"].to_list() == [5 * GAME_SECONDS] * 2
    assert stints["seconds"].max() <= GAME_SECONDS / 2


def test_impact_minutes_add_up_to_forty_minutes_of_five_players() -> None:
    impact = game_player_impact(nba_impact_rows(*_inputs(), league_id="00"), player_dtype=PLAYER)
    team = impact.group_by("team_id").agg(pl.col("minutes").sum())
    assert team["minutes"].round(6).to_list() == [5 * GAME_SECONDS / 60] * 2


def test_flow_and_rate_rows_start_a_half_at_twenty_minutes() -> None:
    # Both builders keep one of four season types and none is the exhibition's, so the schedule row
    # is relabelled to reach their clock; the plays and possessions are untouched.
    pbp, _, possessions, schedule = _inputs()
    schedule = schedule.with_columns(pl.lit("regular-season").alias("season_type"))
    elapsed = nba_score_rows(pbp, schedule, league_id="00")["elapsed"]
    assert (elapsed.min(), elapsed.max()) == (0.0, GAME_SECONDS)
    rates = nba_possession_rate_rows(possessions, schedule, league_id="00")
    assert rates["start_clock"].max() == GAME_SECONDS / 2
