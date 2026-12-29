"""Partial-credit mutations of captured NBA and WNBA play-by-play v3 games."""

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nba.nba_v3_descriptors import add_v3_descriptors
from tools.validation.checks.boxscore_parity_sources import stats_v3_box

_ROOT = Path(__file__).parents[1] / "fixtures/espn/basketball_pbp/v3"


@pytest.fixture(scope="module", params=["nba_play_by_play_2026", "wnba_play_by_play_2025"])
def game(request):
    return add_v3_descriptors(pl.read_parquet(_ROOT / f"{request.param}.parquet"))


def test_assisted_makes_keep_the_team_credit_without_an_attributable_pass_name(game):
    shots = game.filter(pl.col("is_assisted") & (pl.col("team_id") > 0))
    assert shots.height
    team, player = stats_v3_box(shots.drop("assist_player_name"))
    assert team["ast"].sum() == shots.height
    assert player["ast"].sum() == 0


def test_blank_aliases_and_self_assists_never_assign_a_player(game):
    shot = game.filter(pl.col("is_assisted") & (pl.col("person_id") > 0) & pl.col("player_name").is_not_null()).head(1)
    assert shot.height
    team, player = stats_v3_box(shot.with_columns(assist_player_name=pl.col("player_name")))
    assert team["ast"].sum() == 1
    assert player["ast"].sum() == 0
    legacy = shot.drop("is_assisted").with_columns(assist_player_name=pl.lit("  "), player_name=pl.lit("  "))
    team, player = stats_v3_box(legacy)
    assert team["ast"].sum() == player["ast"].sum() == 0


def test_team_and_anonymous_events_never_create_a_player(game):
    rebound = game.filter(pl.col("is_rebound") & (pl.col("team_id") > 0) & (pl.col("person_id") > 0)).head(1)
    assert rebound.height
    team, player = stats_v3_box(rebound.with_columns(person_id=pl.col("team_id")))
    assert player.is_empty() and team["reb"].sum() == 0
    for missing in (0, None):
        team, player = stats_v3_box(rebound.with_columns(person_id=pl.lit(missing, dtype=pl.Int64)))
        assert player.is_empty() and team["reb"].sum() == 1


def test_unknown_free_throw_outcome_is_not_a_make(game):
    attempt = game.filter(pl.col("is_free_throw") & (pl.col("team_id") > 0) & (pl.col("person_id") > 0)).head(1)
    assert attempt.height
    for text in (None, "  ", "   MISS Free Throw", "Unknown", "Free Throw 2 of 2"):
        team, player = stats_v3_box(attempt.with_columns(description=pl.lit(text, dtype=pl.String)))
        for box in (team, player):
            assert box.select("fta", "ftm", "points").row(0) == (1, 0, 0)


def test_unknown_rebound_side_cannot_be_defaulted_to_defense(game):
    rebound = game.filter(pl.col("is_rebound") & (pl.col("team_id") > 0) & (pl.col("person_id") > 0)).head(1)
    assert rebound.height
    team, player = stats_v3_box(rebound.with_columns(is_offensive_rebound=pl.lit(None, dtype=pl.Boolean)))
    for box in (team, player):
        assert box.select("reb", "oreb", "dreb").row(0) == (1, 0, 0)


def test_captured_free_throws_retain_every_confirmed_point(game):
    attempts = game.filter(pl.col("is_free_throw") & (pl.col("team_id") > 0) & (pl.col("person_id") > 0))
    expected = [line for line in attempts["description"] if not line.startswith("MISS ")]
    assert expected and all("PTS)" in line for line in expected)
    for box in stats_v3_box(attempts):
        assert box["fta"].sum() == attempts.height
        assert box["ftm"].sum() == box["points"].sum() == len(expected)
