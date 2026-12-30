"""Offline exercise of two MLB calibration inputs with the captured season panel and pitch feed."""

from pathlib import Path

import polars as pl
import pytest

from tools.models.mlb_game_state import build_wpa_fixture
from tools.models.mlb_hitting import fit_marcel

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"


def test_projection_needs_observed_hitters_in_the_holdout(monkeypatch, capsys):
    history = pl.read_csv(FIXTURES / "mlb_hitting/batter_projection_2022_2024.csv")
    monkeypatch.setattr(fit_marcel, "_load_or_pull_history", lambda: history)
    fit_marcel.main()
    assert "Chosen regression_pa (min OOS MAE): 3000 (mae=0.0206" in capsys.readouterr().out

    history = history.filter(pl.col("season") < 2024)
    with pytest.raises(ValueError, match="no overlap"):
        fit_marcel.main()


def test_prior_loader_and_savant_plate_appearances():
    assert Path(build_wpa_fixture.fit_prior.__file__).name == "fit_mlb_run_distribution_prior.py"
    path = FIXTURES / "mlb_pitching/pitches_2024-06-15.parquet"
    observed = build_wpa_fixture.savant_by_pa(path)
    assert observed.height == 1051
    first = observed.filter((pl.col("game_id") == "744846") & (pl.col("at_bat_index") == 0))
    assert first["savant_home_win_exp"].item() == 0.5
    assert first["savant_wpa"].item() == pytest.approx(0.022)
    ranked = build_wpa_fixture.largest(observed, "savant_wpa", [])
    assert len(ranked) == len(set(ranked)) == 14
    assert ranked[0] not in build_wpa_fixture.largest(observed, "savant_wpa", ranked[:1])
    with pytest.raises(ValueError, match="missing WPA ranking fields"):
        build_wpa_fixture.largest(observed.drop("game_id"), "savant_wpa", [])
    with pytest.raises(ValueError, match="MLB game IDs"):
        build_wpa_fixture.largest(observed.with_columns(pl.col("game_id").cast(pl.Int64)), "savant_wpa", [])
