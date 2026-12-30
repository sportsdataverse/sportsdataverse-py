"""Check the assessment scripts against real archived rows without fitting production artifacts."""

from pathlib import Path

import numpy as np
import polars as pl
import pytest
from scipy.stats import norm, rankdata

from tools import fit_nhl_replacement_level, fit_soccer_vaep
from tools.models.nhl_prediction import capture_oracle, check_xg, fit_pregame, fit_score_saves

FIX = Path(__file__).resolve().parents[1] / "fixtures"
NHL = FIX / "nhl_prediction"
IMPACT = FIX / "nhl_player_impact"


def test_missing_manifest_identity_and_historical_market_schemas():
    # The local v1 fixture has a penalty-shot rate only, no release identity.
    with pytest.raises(ValueError, match="release version"):
        check_xg.verify(IMPACT / "xg_models")
    results = pl.read_parquet(NHL / "results_2023.parquet")
    odds, props = capture_oracle.capture_espn_odds_and_propbets(results, [])
    assert odds.schema == pl.read_parquet_schema(NHL / "espn_odds_sample.parquet")
    assert props.equals(pl.read_parquet(NHL / "espn_propbets_sample.parquet"))


def test_three_way_probabilities_and_labels_use_the_same_order():
    games = pl.read_parquet(NHL / "regulation_holdout_2024_2026.parquet")
    probabilities = fit_score_saves.three_way(games)
    assert probabilities.shape == (3538, 3)
    np.testing.assert_allclose(probabilities.sum(axis=1), 1)
    # The capture uses unsigned scores. Cast before subtracting away goals.
    margin = (games["reg_home"].cast(pl.Int64) - games["reg_away"].cast(pl.Int64)).to_numpy()
    np.testing.assert_array_equal(fit_score_saves.outcome(games), 1 - np.sign(margin))


def test_pregame_loss_recomputes_from_settled_game_results():
    rates = pl.read_parquet(NHL / "team_xg_2023.parquet")
    scores = pl.read_parquet(NHL / "settled_scores_2023.parquet")
    home = rates.filter(pl.col("is_home")).select("game_id", "date", home_abbr="team", away_abbr="opp_team")
    schedule = home.join(scores, on="game_id", validate="1:1")
    assert schedule.height == 1312
    constants = fit_pregame.get_constants("nhl")
    rows = fit_pregame.walk(rates, schedule, constants)
    fitted = fit_pregame.fit(rows, constants)
    margins = rows["exp_margin"].to_numpy() - constants.hfa + fitted.hfa
    expected = norm.cdf(margins / fitted.margin_sd)
    assert fitted.brier == pytest.approx(np.mean((rows["home_win"].to_numpy() - expected) ** 2))


def test_penalty_belongs_to_the_league_grid():
    shifts = pl.read_parquet(IMPACT / "montreal_2009_10_shifts.parquet")
    pbp = pl.read_parquet(IMPACT / "montreal_2009_10_pbp.parquet")
    stints = fit_nhl_replacement_level.build_stints(shifts, pbp)
    penalty = fit_nhl_replacement_level.selected_penalty(stints)
    assert penalty in fit_nhl_replacement_level.get_constants("nhl", "v1").rapm_lambda_grid


def test_vaep_cells_and_tied_ranks_on_statsbomb_game_8658():
    actions = pl.read_csv(FIX / "socceraction/8658_spadl.csv")
    cells = fit_soccer_vaep.cell(actions)
    assert len(cells) == actions.height
    assert cells.min() >= 0 and cells.max() < np.prod(fit_soccer_vaep.GRID)
    np.testing.assert_array_equal(fit_soccer_vaep.ranks(cells), rankdata(cells))
