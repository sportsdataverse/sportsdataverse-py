"""Replay the offline evaluation helpers on committed MLB captures."""

from pathlib import Path

import numpy as np
import polars as pl
import pytest

from tools.models.mlb_fielding import baserunning_baseline, score_catcher_blocking
from tools.models.mlb_hitting import fit_grid
from tools.models.mlb_pitching import component_audit, evaluate, fit_command_plus, fit_stuff_plus

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"


def test_unobserved_movements_are_not_confirmed_holds(monkeypatch):
    # The two samples overlap in only 44 games. The other games would award
    # credit for 16,391 holds by falling through a null out/advance comparison.
    pitches = pl.read_parquet(FIXTURES / "mlb_fielding/baserunning_plays_2024.parquet")
    runners = pl.read_parquet(FIXTURES / "mlb_player_value/runners_2024.parquet")
    monkeypatch.setattr(baserunning_baseline, "load_mlb_runners", lambda _: runners)
    opportunities = baserunning_baseline.advancement_opportunities(pitches)
    truth = baserunning_baseline.movements(2024)
    keys = ["game_pk", "at_bat_number", "runner_id"]
    observed = opportunities.join(truth, on=keys, how="semi")
    assert observed.height == 361
    assert baserunning_baseline.agreement(observed, 2024) == 1
    assert baserunning_baseline.agreement(opportunities, 2024) == pytest.approx(361 / 25968)
    with pytest.raises(ValueError, match="No baserunning opportunities"):
        baserunning_baseline.agreement(opportunities.clear(), 2024)


def test_loose_pitch_placements_reconcile_on_runner_capture():
    pitches = pl.read_parquet(FIXTURES / "mlb_fielding/blocking_pitches_2024.parquet")
    runners = pl.read_parquet(FIXTURES / "mlb_fielding/loose_ball_runners_2024.parquet")
    assert score_catcher_blocking.found(pitches, runners, "wild_pitch") == 1439
    assert score_catcher_blocking.found(pitches, runners, "passed_ball") == 239


def test_grid_predictions_follow_batted_ball_order():
    pitches = pl.read_parquet(FIXTURES / "mlb_hitting/statcast_sample_2024.parquet")
    bins = fit_grid._add_val(pitches, ev_min=0, ev_w=2, la_min=-90, la_w=2)
    grid = fit_grid._build_grid(bins)
    contact = bins.filter(
        (pl.col("type") == "X") & pl.col("launch_speed").is_not_null() & pl.col("launch_angle").is_not_null()
    )
    estimates = fit_grid._predict(contact, grid, 5, "ba")
    assert estimates.shape == (14216,)
    np.testing.assert_allclose(estimates[::-1], fit_grid._predict(contact.reverse(), grid, 5, "ba"))


def test_pitching_diagnostics_preserve_signed_ranks_and_clustered_limits():
    from scipy.stats import spearmanr

    assert fit_command_plus.load_corpus is fit_stuff_plus.load_corpus
    rows = pl.read_parquet(FIXTURES / "mlb_pitching/incumbent_arsenals_2025.parquet")
    name = "mlb_stuff_plus"
    expected = spearmanr(rows[name], rows["run_value_per_100"]).statistic
    assert evaluate._rho(rows, name, "run_value_per_100") == pytest.approx(expected)
    pitches = pl.read_parquet(FIXTURES / "mlb_pitching/pitches_2024-06-15.parquet").drop_nulls("release_speed")
    game = pitches["game_pk"].to_numpy()
    speed = pitches["release_speed"].to_numpy()
    low, high = component_audit._game_interval(game, speed)
    assert low < speed.mean() < high
