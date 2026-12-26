"""Games whose period clock is not the league's own, on their real published rows.

``tests/fixtures/nba_two_half_game`` holds the Rising Stars game 0031300002, two 20-minute halves, and
``tests/fixtures/nba_short_quarter_game`` the Rising Stars game 0031800003, four 10-minute quarters (READMEs
there), and ``tests/fixtures/wnba_twelve_minute_start_game`` a WNBA game whose quarters open on a 12:00
row and run from 10:00. A period taken as longer than it was gives its ten starters minutes that were never played.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._common.game_impact import game_player_impact
from sportsdataverse._common.game_stints import game_stints
from sportsdataverse.nba.nba_game_flow import nba_score_rows
from sportsdataverse.nba.nba_game_impact import nba_impact_rows
from sportsdataverse.nba.nba_game_stints import nba_stint_rows
from sportsdataverse.nba.nba_team_season_rates import nba_possession_rate_rows

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
#: Fixture -> its period lengths; both games are 40 minutes.
GAMES = {"nba_two_half_game": [1200.0] * 2, "nba_short_quarter_game": [600.0] * 4}
GAME_SECONDS = 2400
PLAYER = pl.Int64()


def _inputs(game: str) -> tuple[pl.DataFrame, ...]:
    names = ("pbp", "lineups", "possessions", "schedule")
    return tuple(pl.read_parquet(FIXTURES / game / f"{name}.parquet") for name in names)


@pytest.mark.parametrize("game", GAMES)
def test_the_clock_starts_each_period_at_its_length(game: str) -> None:
    clock = _inputs(game)[0].group_by("period").agg(pl.col("seconds_remaining").max()).sort("period")
    assert clock["seconds_remaining"].to_list() == GAMES[game]


@pytest.mark.parametrize("game", GAMES)
def test_stint_seconds_add_up_to_forty_minutes_of_five_players(game: str) -> None:
    stints = game_stints(nba_stint_rows(*_inputs(game), league_id="00"), player_dtype=PLAYER)
    team = stints.group_by("team_id").agg(pl.col("seconds").sum())
    assert team.height == 2
    assert team["seconds"].to_list() == [5 * GAME_SECONDS] * 2
    assert stints["seconds"].max() <= GAMES[game][0]
    assert stints["clock_in"].max() == GAMES[game][0]


@pytest.mark.parametrize("game", GAMES)
def test_impact_minutes_add_up_to_forty_minutes_of_five_players(game: str) -> None:
    impact = game_player_impact(nba_impact_rows(*_inputs(game), league_id="00"), player_dtype=PLAYER)
    team = impact.group_by("team_id").agg(pl.col("minutes").sum())
    assert team["minutes"].round(6).to_list() == [5 * GAME_SECONDS / 60] * 2


def test_flow_and_rate_rows_start_a_half_at_twenty_minutes() -> None:
    # Both builders keep one of four season types and none is the exhibition's, so the schedule row
    # is relabelled to reach their clock; the plays and possessions are untouched.
    pbp, _, possessions, schedule = _inputs("nba_two_half_game")
    schedule = schedule.with_columns(pl.lit("regular-season").alias("season_type"))
    elapsed = nba_score_rows(pbp, schedule, league_id="00")["elapsed"]
    assert (elapsed.min(), elapsed.max()) == (0.0, GAME_SECONDS)
    rates = nba_possession_rate_rows(possessions, schedule, league_id="00")
    assert rates["start_clock"].max() == GAME_SECONDS / 2


def test_a_quarter_that_opens_on_a_twelve_minute_row_is_still_ten_minutes() -> None:
    inputs = _inputs("wnba_twelve_minute_start_game")
    pbp, schedule = inputs[0], inputs[3]
    assert pbp.filter(pl.col("seconds_remaining") > 600)["seconds_remaining"].unique().to_list() == [720.0]
    stints = game_stints(nba_stint_rows(*inputs, league_id="10"), player_dtype=PLAYER)
    periods = stints.group_by("team_id", "period").agg(pl.col("seconds").sum())
    assert periods.height == 8
    assert periods["seconds"].unique().to_list() == [5 * 600.0]
    assert (stints["seconds"].min() >= 0, stints["clock_in"].max()) == (True, 600.0)
    elapsed = nba_score_rows(pbp, schedule, league_id="10")["elapsed"]
    assert (elapsed.min(), elapsed.max()) == (0.0, GAME_SECONDS)
