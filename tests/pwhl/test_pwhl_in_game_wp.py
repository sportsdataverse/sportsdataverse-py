"""The PWHL live win probability: game state from captured games, and the held-out seasons scored again."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nhl.nhl_market import nhl_in_game_win_prob
from sportsdataverse.pwhl import pwhl_in_game_win_prob
from sportsdataverse.pwhl._impact_contract import pwhl_game_state

ROOT = Path(__file__).resolve().parents[2]
GAMES = ROOT / "tests" / "fixtures" / "pwhl_player_impact"
HOLDOUT = ROOT / "tests" / "fixtures" / "pwhl_prediction" / "in_game_wp_holdout_plays.parquet"
TOOLS = ROOT / "tools" / "models" / "pwhl_prediction"
MODELS = ROOT / "sportsdataverse" / "nhl" / "models"

# game: (file, home and away score before any shootout, last period, rows with the home / away net empty)
FINALS = {
    61: ("incoming_goalie_first_pbp", 2, 6, 3, 0, 0),  # a goalie swap lists the one coming in first
    105: ("play_by_play_2025_slice", 3, 1, 3, 2, 3),
    106: ("play_by_play_2025_slice", 3, 3, 5, 5, 2),  # won 4-3 in a shootout
    107: ("play_by_play_2025_slice", 3, 4, 4, 2, 0),
    108: ("play_by_play_2025_slice", 3, 2, 3, 0, 7),
    109: ("play_by_play_2025_slice", 1, 2, 3, 7, 0),
    161: ("penalty_shot_pbp", 3, 2, 4, 0, 0),
    329: ("late_pull_pbp", 4, 0, 3, 0, 3),
}


def _game(game_id: int) -> pl.DataFrame:
    plays = pl.read_parquet(GAMES / f"{FINALS[game_id][0]}.parquet")
    return plays.filter(pl.col("game_id").cast(pl.Int64) == game_id)


@pytest.mark.parametrize("game_id", FINALS)
def test_the_state_follows_a_real_game_to_its_final_score(game_id) -> None:
    _, home, away, last_period, home_empty, away_empty = FINALS[game_id]
    game = _game(game_id)
    state = pwhl_game_state(game)
    assert state.height == game.height
    assert state.null_count().sum_horizontal().item() == 0
    assert state.select("home_score", "away_score", "period").row(-1) == (home, away, last_period)
    clock = state["game_seconds_remaining"]
    assert clock[0] == 3600 and clock.is_sorted(descending=True)
    assert (state["home_goalie_in"] == 0).sum() == home_empty
    assert (state["away_goalie_in"] == 0).sum() == away_empty
    assert set(state["home_skaters"]) | set(state["away_skaters"]) <= {3, 4, 5, 6}


def test_a_shootout_is_tied_even_strength_overtime() -> None:
    state = pwhl_game_state(_game(106)).filter(pl.col("period_type") == "SHOOTOUT")
    assert state.height > 0
    assert state.drop("game_id").unique().rows() == [(5, "SHOOTOUT", 0, 3, 3, 3, 3, 1, 1)]


def test_the_leagues_goal_only_columns_and_shift_counts_change_nothing() -> None:
    game = _game(105)
    leaks = ["power_play", "short_handed", "empty_net", "skaters_home", "skaters_away", "strength_state"]
    assert pwhl_game_state(game.drop(leaks)).equals(pwhl_game_state(game))


def test_a_game_so_far_scores_as_it_does_in_the_whole_game() -> None:
    game = _game(107)
    whole = pwhl_in_game_win_prob(game, 0.55)["home_win_prob"]
    seen = [n for n in range(1, game.height) if game["time_of_period"][n] != game["time_of_period"][n - 1]]
    for n in seen[::10]:  # a cut inside one second can still miss that second's penalty or goalie change
        so_far = pwhl_in_game_win_prob(game.head(n), 0.55)["home_win_prob"]
        assert so_far.to_list() == pytest.approx(whole.head(n).to_list(), abs=1e-12)


def test_the_win_probability_starts_near_the_pregame_number_and_ends_at_the_result() -> None:
    first, last = {}, {}
    for game_id in FINALS:
        wp = pwhl_in_game_win_prob(_game(game_id), 0.55)["home_win_prob"]
        first[game_id], last[game_id] = wp[0], wp[-1]
    assert all(abs(p - 0.55) < 0.02 for p in first.values())
    assert last[107] == 0.0 and last[161] == 1.0  # overtime goals
    assert min(last[g] for g in (105, 108, 329)) > 0.97 and last[109] < 0.03
    assert 0.45 < last[106] < 0.6  # the shootout is not decided here


def test_nhl_shaped_and_empty_plays_pass_through() -> None:
    state = pwhl_game_state(_game(105)).with_columns(event_id=pl.lit(1))
    assert pwhl_in_game_win_prob(state, 0.55).equals(nhl_in_game_win_prob(state, 0.55, league="pwhl"))
    assert pwhl_in_game_win_prob(_game(105).clear(), 0.55).schema == {"home_win_prob": pl.Float64}


def test_the_shipped_coefficients_are_the_nhl_models() -> None:
    nhl, pwhl = (json.loads((MODELS / f"{lg}_in_game_wp.json").read_text(encoding="utf-8")) for lg in ("nhl", "pwhl"))
    for key in ("features", "coef", "intercept", "time_floor_sec"):
        assert pwhl[key] == nhl[key], "refit one of the two: rerun train_pwhl_in_game_wp.py and update this test"


@pytest.fixture(scope="module")
def trainer():
    spec = importlib.util.spec_from_file_location("train_pwhl_in_game_wp", TOOLS / "train_pwhl_in_game_wp.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_the_shipped_function_repeats_the_holdout_record_and_its_three_tests(trainer) -> None:
    """162 games of 2025-26 and 2026-27: log loss 0.5140, 0.6741 for the pregame number, 0.5154 for score and time."""
    record = json.loads((TOOLS / "in_game_wp_pwhl_holdout.json").read_text(encoding="utf-8"))
    assert record["shipped"] == record["chosen"] == "nhl"
    assert all(record["holdout"]["nhl"]["tests"].values())
    plays = pl.read_parquet(HOLDOUT)
    assert plays["game_id"].n_unique() == record["holdout"]["nhl"]["games"] == 162
    p = np.concatenate(
        [
            pwhl_in_game_win_prob(game, game["pregame"][0])["home_win_prob"].to_numpy()
            for game in plays.partition_by("game_id", maintain_order=True)
        ]
    )
    y = plays["home_win"].to_numpy().astype(float)
    kept = record["holdout"]["nhl"]["scores"]
    assert trainer.row_ll(y, p).mean() == pytest.approx(kept["nhl"]["log_loss"], abs=1e-6)
    minus = trainer.boot(plays, y, p, {"pregame": plays["pregame"].to_numpy()})
    assert minus["pregame"]["log_loss"]["ci95"][1] < 0  # observed -0.110
    assert kept["nhl"]["log_loss"] <= kept["score_time"]["log_loss"]
    low, high = minus["calibration"]["slope_ci95"]  # observed 0.744 to 1.344
    assert low <= 1 <= high


def test_a_season_in_its_first_dates_has_no_pregame_ratings(trainer) -> None:
    names = ("play_by_play_2025_slice", "pwhl_schedule_2025_slice", "game_info_2025_slice")
    slices = tuple(pl.read_parquet(GAMES / f"{name}.parquet") for name in names)
    priors = trainer.asof_priors({2025: slices}, 2025)
    assert priors.is_empty()
    assert priors.schema == {"game_id": pl.Int64, "pregame_asof": pl.Float64}


def test_the_simplest_candidate_within_one_standard_error_is_chosen(trainer) -> None:
    record = json.loads((TOOLS / "in_game_wp_pwhl_holdout.json").read_text(encoding="utf-8"))
    rows = record["development"]["cross_validation"]
    assert trainer.choose(rows) == "nhl"
    tighter = [{**r, "se": r["se"] / 10} for r in rows]
    assert trainer.choose(tighter) == "ridge_10000"


def test_the_ridge_runs_from_the_refit_to_the_nhl_coefficients(trainer) -> None:
    nhl = json.loads(trainer.NHL_PATH.read_text(encoding="utf-8"))
    plays = pl.read_parquet(HOLDOUT)
    center = np.append(nhl["coef"], nhl["intercept"])
    X, y = trainer._wp_design(trainer.features(plays), nhl), plays["home_win"].to_numpy().astype(float)
    refit = trainer.fit_all(plays, nhl, only="refit")["refit"]
    free = trainer.ridge_to(X, y, center, 1e-6)
    assert free == pytest.approx([*refit["coef"], refit["intercept"]], abs=2e-2)
    assert trainer.ridge_to(X, y, center, 1e12) == pytest.approx(center, abs=1e-4)
