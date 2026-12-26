"""Games whose stats feed has a period nobody played, on their real published rows.

``tests/fixtures/nba_unplayed_periods`` and ``tests/fixtures/wnba_blank_period_zero`` (READMEs there) hold the four
there are. Read as periods, those rows gave the games 60, 53, 48 and 60 minutes.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._common.game_flow import attach_home_wp, game_flow
from sportsdataverse._common.game_impact import game_player_impact
from sportsdataverse._common.game_stints import game_stints
from sportsdataverse.nba.nba_game_flow import nba_score_rows
from sportsdataverse.nba.nba_game_impact import nba_impact_rows
from sportsdataverse.nba.nba_game_stints import nba_stint_rows
from sportsdataverse.nba.nba_team_season_rates import nba_possession_rate_rows

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
#: Game -> its fixture, the periods played and the minutes they last.
GAMES = {
    "0011000018": ("nba_unplayed_periods", [1, 2, 3, 4], 48),
    "0021500916": ("nba_unplayed_periods", [1, 2, 3, 4], 48),
    "0012100014": ("nba_unplayed_periods", [1, 2, 3], 36),
    "1020300120": ("wnba_blank_period_zero", [1, 2], 40),
}
PLAYER = pl.Int64()


def _league(game: str) -> str:
    return game[:2]


def _inputs(game: str) -> tuple[pl.DataFrame, ...]:
    names = ("pbp", "lineups", "possessions", "schedule")
    frames = (pl.read_parquet(FIXTURES / GAMES[game][0] / f"{name}.parquet") for name in names)
    return tuple(f.filter(pl.col("game_id") == game) for f in frames)


@pytest.mark.parametrize("game", GAMES)
def test_impact_minutes_are_the_minutes_played(game: str) -> None:
    impact = game_player_impact(nba_impact_rows(*_inputs(game), league_id=_league(game)), player_dtype=PLAYER)
    minutes = impact.group_by("team_id").agg(pl.col("minutes").sum())["minutes"]
    assert minutes.round(6).to_list() == [5 * GAMES[game][2]] * 2


@pytest.mark.parametrize("game", GAMES)
def test_stints_cover_the_periods_played(game: str) -> None:
    stints = game_stints(nba_stint_rows(*_inputs(game), league_id=_league(game)), player_dtype=PLAYER)
    assert sorted(stints["period"].unique()) == GAMES[game][1]
    assert stints.group_by("team_id").agg(pl.col("seconds").sum())["seconds"].to_list() == [300 * GAMES[game][2]] * 2


def test_an_overtime_only_opened_is_no_overtime_in_the_game_flow() -> None:
    pbp, _, _, schedule = _inputs("0021500916")
    rows = nba_score_rows(pbp, schedule, league_id="00")
    assert (rows["game_seconds"].unique().to_list(), rows["elapsed"].max()) == ([2880], 2880.0)
    assert rows.select(pl.col("home_score", "away_score").last()).row(0) == schedule.select("home_pts", "away_pts").row(
        0
    )


def test_a_game_called_off_after_three_quarters_ends_there() -> None:
    pbp, _, possessions, schedule = _inputs("0012100014")
    rows = nba_score_rows(pbp, schedule, league_id="00", season_type="preseason")
    stops = nba_possession_rate_rows(possessions, schedule, league_id="00", season_type="preseason")
    assert (rows["game_seconds"].unique().to_list(), rows["elapsed"].max()) == ([2160], 2160.0)
    flow = game_flow(attach_home_wp(rows, league="nba"), stops)
    held = flow.select(pl.col("lead_sec") + pl.col("trail_sec") + pl.col("tied_sec")).to_series()
    assert held.to_list() == [2160.0, 2160.0]
