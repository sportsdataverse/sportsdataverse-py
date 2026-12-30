"""Credit-level checks on the published NHL and PWHL games, with damaged rows isolated."""

from pathlib import Path

import polars as pl
import pytest

from tools.validation.checks.boxscore_parity_sources import nhl_box, pwhl_box

FIX = Path(__file__).parents[1] / "fixtures"


@pytest.fixture
def pwhl():
    return pl.read_parquet(FIX / "pwhl_player_impact/play_by_play_2025_slice.parquet")


@pytest.fixture
def nhl():
    return pl.read_parquet(FIX / "nhl_live_pbp/released.parquet")


def test_nhl_goal_cannot_credit_the_scorer_or_one_helper_twice(nhl):
    goal = nhl.filter(
        (pl.col("event_type") == "GOAL")
        & (pl.col("period_type") != "SHOOTOUT")
        & (pl.col("event_player_2_type") == "Assist")
        & (pl.col("event_player_3_type") == "Assist")
    ).head(1)
    assert nhl_box(goal)[0]["assists"].item() == 2
    for actor in ("event_player_1_id", "event_player_2_id"):
        team, player = nhl_box(goal.with_columns(event_player_3_id=pl.col(actor)))
        assert team["assists"].item() == player["assists"].sum() == 1
        assert player.filter(pl.col("goals") == 1)["assists"].item() == 0
    assert nhl_box(goal.with_columns(period_type=pl.lit("SHOOTOUT")))[0].is_empty()


def test_pwhl_second_helper_can_survive_missing_first(pwhl):
    goal = pwhl.filter(pl.col("event") == "goal").drop_nulls(["player_id", "player_two_id", "player_three_id"]).head(1)
    assert pwhl_box(goal)[0]["assists"].item() == 2
    for first in (pl.lit(None), pl.col("player_id"), pl.col("player_three_id")):
        team, player = pwhl_box(goal.with_columns(player_two_id=first))
        assert team["assists"].item() == 1
        assert player.filter(pl.col("assists") == 1)["player_id"].item() == int(goal["player_three_id"].item())


@pytest.mark.parametrize("bad", [None, -1, 1.5, True, "unknown"])
def test_incomplete_penalty_never_turns_into_zero_or_a_partial_sum(pwhl, bad):
    penalty = pwhl.filter(pl.col("event") == "penalty").drop_nulls(["player_two_id", "penalty_length"]).head(1)
    team, player = pwhl_box(penalty)
    assert team["penalty_minutes"].item() == player["penalty_minutes"].item() > 0
    damaged = penalty.with_columns(penalty_length=pl.lit(bad))
    for box in pwhl_box(damaged):
        assert box["penalty_minutes"].item() is None
        assert box["shots"].item() == 0
    missing = penalty.with_columns(penalty_length=pl.lit(None, dtype=penalty.schema["penalty_length"]))
    for box in pwhl_box(pl.concat([penalty, missing])):
        assert box["penalty_minutes"].item() is None


def test_unknown_nhl_minutes_leave_other_skater_credits_intact(nhl):
    penalties = nhl.filter(
        (pl.col("event_type") == "PENALTY")
        & (pl.col("secondary_type") != "match-penalty")
        & (pl.col("penalty_minutes") > 0)
    ).drop_nulls("event_player_1_id")
    damaged = penalties.with_columns(penalty_minutes=pl.lit(None))
    for box in nhl_box(damaged):
        assert box.height and box["pim"].null_count() == box.height
        assert box["goals"].sum() == 0


def test_fractional_hockey_id_cannot_transfer_a_goal_to_another_player(pwhl):
    goal = pwhl.filter(pl.col("event") == "goal").drop_nulls(["player_id", "team_id"]).head(1)
    damaged = goal.with_columns(player_id=pl.col("player_id").cast(pl.Float64) + 0.5)
    team, player = pwhl_box(damaged)
    assert team["goals"].item() == 1
    assert not player.filter(pl.col("goals") > 0).height
    for bad in (pl.lit(0), pl.lit(True), pl.lit("unknown"), pl.col("team_id").cast(pl.Float64) + 0.5):
        team, _ = pwhl_box(goal.with_columns(team_id=bad))
        assert team["team_id"].item() is None


def test_blocker_side_is_scoped_to_the_same_game_and_ambiguous_credits_stay_open(pwhl):
    shots = pwhl.filter(pl.col("event") == "shot").drop_nulls(["player_id", "team_id"])
    blocks = pwhl.filter(pl.col("event") == "blocked_shot").drop_nulls(["team_id", "player_two_id"])
    keys = ["game_id", "player_two_id"]
    matching = shots.select("game_id", player_two_id=pl.col("player_id").cast(blocks.schema["player_two_id"]))
    block = blocks.join(matching, on=keys, how="semi").head(1)
    game, blocker = block.select(keys).row(0)
    shot = shots.filter((pl.col("game_id") == game) & (pl.col("player_id").cast(pl.Int64) == int(blocker))).head(1)
    own_side = block.with_columns(team_id=pl.lit(shot["team_id"].item(), dtype=block.schema["team_id"]))
    sides = {int(shot[key].item()) for key in ("home_team_id", "away_team_id")}
    (opponent,) = sides - {int(shot["team_id"].item())}
    wrong_side = shot.with_columns(team_id=pl.lit(str(opponent)).cast(shot.schema["team_id"]))

    def credited(extra):
        _, players = pwhl_box(pl.concat([own_side, extra], how="vertical_relaxed"))
        return players.filter(pl.col("blocked_shots") == 1)["team_id"].item()

    assert credited(shot) == int(shot["team_id"].item())
    assert credited(shot.with_columns(game_id=pl.col("game_id") + 1)) == opponent
    assert credited(pl.concat([shot, wrong_side], how="vertical_relaxed")) is None
