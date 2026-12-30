"""Evidence on released hockey games and deliberately damaged copies."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation.box_hockey_evidence import hockey
from tools.validation.checks.boxscore_parity_sources import nhl_box, pwhl_box

FIX = Path(__file__).parents[1] / "fixtures"
CONVENTION = "Check the one-goal shootout convention"


def _pwhl(game: int) -> pl.DataFrame:
    return pl.read_parquet(FIX / "pwhl_player_impact/play_by_play_2025_slice.parquet").filter(game_id=game)


def _nhl() -> pl.DataFrame:
    return pl.read_parquet(FIX / "nhl_live_pbp/released.parquet").filter(game_id=2012020100)


def test_nhl_shootout_excludes_markers_and_preserves_skater_credit():
    plays = _nhl()
    team = dict(game_id=2012020100, stat="goals", team_id="SJS", official=3, rebuilt=2)
    report = hockey(plays, team, nhl=True)
    assert report["side_goals"] == 2
    assert report["side_shootout_attempts"] == 3
    assert report["side_shootout_conversions"] == 2
    assert report["flags"] == [CONVENTION]
    assert CONVENTION not in hockey(plays, dict(team, team_id="EDM"), nhl=True)["flags"]
    assert CONVENTION not in hockey(plays, dict(team, official=4), nhl=True)["flags"]
    skater = hockey(plays, dict(team, player_id=8474053), nhl=True)
    assert skater["player_goals"] == 1
    assert CONVENTION not in skater["flags"]
    json.dumps(report, allow_nan=False)


def test_nhl_missing_period_and_invalid_scorer():
    plays = _nhl()
    team = dict(game_id=2012020100, stat="goals", team_id="SJS", official=3, rebuilt=2)
    damaged = plays.with_columns(
        period_type=pl.when(pl.col("event_player_1_id") == 8474053).then(None).otherwise("period_type")
    )
    report = hockey(damaged, team, nhl=True)
    assert report["game_goals_unknown_period"] >= 1
    assert CONVENTION not in report["flags"]
    missing = plays.with_columns(
        event_player_1_id=pl.when(pl.col("event_player_1_id") == 8474053).then(8474053.5).otherwise("event_player_1_id")
    )
    assert hockey(missing, team, nhl=True)["side_goals_without_scorer"] == 1


def test_pwhl_shootout_requires_both_sides_and_known_outcomes():
    plays = _pwhl(106)
    team = dict(game_id=106, stat="goals", team_id=3, official=4, rebuilt=3)
    report = hockey(plays, team, nhl=False)
    assert report["side_goals"] == 3
    assert report["side_shootout_attempts"] == 5
    assert report["side_shootout_conversions"] == 1
    assert report["flags"] == [CONVENTION]
    partial = hockey(plays.drop("goal"), team, nhl=False)
    assert partial["game_unknown_shootout_outcomes"] == 10
    assert CONVENTION not in partial["flags"]
    one_side = plays.filter(~((pl.col("event") == "shootout") & (pl.col("team_id") == 5)))
    assert CONVENTION not in hockey(one_side, team, nhl=False)["flags"]


def test_pwhl_blocker_fallback_independent_and_conflicting_sides():
    game = _pwhl(105)
    blocks = game.filter((pl.col("event") == "blocked_shot") & (pl.col("player_two_id") == 2))
    example = dict(game_id=105, team_id=1, player_id=2, stat="blocked_shots")
    fallback = hockey(blocks, example, nhl=False)
    assert fallback["game_block_rows"] == fallback["side_credited_blocks"] == 3
    assert fallback["independent_shooting_sides"] == 0
    assert "No independent shooting side for this blocker" in fallback["flags"]

    shot = game.filter(event="shot").head(1).with_columns(player_id=pl.lit(2), team_id=pl.lit(6))
    independent = hockey(pl.concat([blocks, shot], how="vertical_relaxed"), example, nhl=False)
    assert independent["independent_shooting_sides"] == 1
    assert independent["side_credited_blocks"] == independent["unassigned_blocks"] == 0

    both = pl.concat([blocks, shot, shot.with_columns(team_id=pl.lit(1))], how="vertical_relaxed")
    conflict = hockey(both, example, nhl=False)
    assert conflict["independent_shooting_sides"] == 2
    assert conflict["unassigned_blocks"] == 3
    assert "Conflicting shooting sides for this blocker" in conflict["flags"]
    json.dumps(conflict, allow_nan=False)

    incomplete = both.with_columns(home_team_id=pl.lit(None))
    unresolved = hockey(incomplete, example, nhl=False)
    assert unresolved["independent_shooting_sides"] == 0
    assert unresolved["game_block_rows_invalid_matchup"] == unresolved["unassigned_blocks"] == 3


@pytest.mark.parametrize("missing", [True, False])
def test_pwhl_matchup_needed_for_shootout_signal_but_not_direct_credit(missing):
    game = _pwhl(106).with_columns(home_team_id=pl.lit(None) if missing else pl.col("away_team_id"))
    example = dict(game_id=106, stat="goals", team_id=3, official=4, rebuilt=3)
    report = hockey(game, example, nhl=False)
    teams, _ = pwhl_box(game)
    assert report["side_goals"] == teams.filter(team_id=3)["goals"].item() == 3
    assert report["game_scoring_rows_invalid_matchup"] == 16
    assert CONVENTION not in report["flags"]


def test_nhl_block_counts_exclude_shootout_missing_period_and_non_block_reasons():
    event = (
        pl.read_parquet(FIX / "nhl_live_pbp/released.parquet")
        .filter((pl.col("event_type") == "BLOCKED_SHOT") & (pl.col("event_player_2_id") > 0))
        .drop_nulls(["event_team_abbr"])
        .head(1)
    )
    example = dict(
        game_id=event["game_id"].item(),
        team_id=event["event_team_abbr"].item(),
        player_id=int(event["event_player_2_id"].item()),
        stat="blocked_shots",
    )
    damaged = pl.concat([event] * 5).with_columns(
        period_type=pl.Series(["REGULAR", "REGULAR", "REGULAR", "SHOOTOUT", None]),
        reason=pl.Series(["blocked", None, "wide", "wide", "blocked"]),
    )
    report = hockey(damaged, example, nhl=True)
    _, players = nhl_box(damaged)
    assert report["side_raw_block_rows"] == 5
    assert report["side_excluded_period_rows"] == 2
    assert report["side_excluded_reason_rows"] == 1
    assert report["side_credited_blocks"] == players["blocked_shots"].sum() == 2


def test_hockey_requires_exact_game():
    with pytest.raises(ValueError, match="one matching hockey game"):
        hockey(pl.concat([_pwhl(105), _pwhl(106)]), {"game_id": 105}, nhl=False)
