"""The two levels the PWHL's ratings sit on, and one spelling of Montréal.

Fixtures (``tests/fixtures/pwhl_prediction/README.md``): ``season_levels_2024_2026.parquet`` is every game of three
regular seasons; ``montreal_2024_*.parquet`` are Montréal's first four games, whose schedule says ``"Montreal"``.
"""

from __future__ import annotations

import importlib
import importlib.util
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nhl.nhl_prediction_constants import get_constants
from sportsdataverse.pwhl import pwhl_loaders, pwhl_predict_games

_ROOT = Path(__file__).resolve().parents[2]
_FIX = _ROOT / "tests" / "fixtures" / "pwhl_prediction"
_props = importlib.import_module("sportsdataverse.pwhl.pwhl_player_props")
_ratings = importlib.import_module("sportsdataverse.pwhl.pwhl_team_ratings")


def _tool():
    spec = importlib.util.spec_from_file_location("fit_levels", _ROOT / "tools" / "fit_pwhl_pregame_levels.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_levels_are_the_means_of_three_complete_seasons():
    """xG 1.589 / 1.696 / 1.575 a team, goals 4.833 / 5.022 / 4.667 a game (observed 2026-12-27)."""
    games = pl.read_parquet(_FIX / "season_levels_2024_2026.parquet")
    assert games.group_by("season").len().sort("season").rows() == [(2024, 72), (2025, 90), (2026, 120)]
    const = get_constants("pwhl")
    assert _tool().levels(games) == (const.avg_xgf, const.avg_total_goals) == (1.62, 4.84)


@pytest.fixture
def first_season(monkeypatch) -> pl.DataFrame:
    """Serve Montréal's first four games; returns the schedule as the league publishes it."""
    for name, part in {
        "load_pwhl_schedules": "schedule",
        "load_pwhl_pbp": "pbp",
        "load_pwhl_game_info": "game_info",
        "load_pwhl_skater_boxscores": "skater_box",
    }.items():
        monkeypatch.setattr(
            pwhl_loaders, name, lambda seasons, part=part: pl.read_parquet(_FIX / f"montreal_2024_{part}.parquet")
        )
    schedule = pwhl_loaders.load_pwhl_schedules(2024)
    names = {*schedule["home_team"], *schedule["away_team"]}
    assert "Montreal" in names and "Montréal" not in names
    return schedule


def test_the_first_season_rates_montreal_under_the_name_it_has_now(first_season):
    teams = _ratings.pwhl_team_ratings(2024)["team"].to_list()
    assert sorted(teams) == ["Boston", "Minnesota", "Montréal", "New York", "Ottawa"]


def test_a_first_season_game_finds_the_ratings(first_season):
    ratings = _ratings.pwhl_team_ratings(2024)
    games = first_season.select("game_id", "home_team", "away_team", neutral_site=pl.lit(False))
    preds = pwhl_predict_games(games, ratings)
    assert preds["home_win_prob"].null_count() == 0
    assert (preds["home_team"] == "Montréal").sum() + (preds["away_team"] == "Montréal").sum() == 4
    # ratings saved by an earlier version still say "Montreal"
    old = ratings.with_columns(pl.col("team").replace({"Montréal": "Montreal"}))
    assert pwhl_predict_games(games, old).equals(preds)
    assert _props.pwhl_game_total(games, old)["exp_total"].equals(preds["exp_total"])


def test_a_first_season_skater_finds_the_ratings(first_season):
    """The props look ratings up by team name; a name with none is given an average opponent without a word."""
    assert set(_props._pwhl_props_box(2024)["team_abbrev"]) == set(_ratings.pwhl_team_ratings(2024)["team"])
    assert "Montréal" in set(_props.pwhl_player_props(2024, stats=("shots",))["opp_team"])
