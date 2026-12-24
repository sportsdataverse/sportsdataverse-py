"""``tools/fit_pwhl_impact_rates.py`` on five captured games (the fit itself needs the network)."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import polars as pl
import pytest

_ROOT = Path(__file__).resolve().parents[2]
_FIX = _ROOT / "tests" / "fixtures" / "pwhl_player_impact"
_spec = importlib.util.spec_from_file_location("fit_pwhl", _ROOT / "tools" / "fit_pwhl_impact_rates.py")
fit = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(fit)

pytestmark = pytest.mark.filterwarnings("ignore:Comparisons with None always result in null:UserWarning")


@pytest.fixture
def games(monkeypatch) -> None:
    for name, file in (("load_pwhl_pbp", "play_by_play_2025_slice"), ("load_pwhl_shifts", "shifts_2025_slice")):
        monkeypatch.setattr(fit, name, lambda seasons, file=file: pl.read_parquet(_FIX / f"{file}.parquet"))


def test_a_power_play_scores_more_than_twice_as_often(games) -> None:
    rates = fit.season_rates(fit.load_pwhl_pbp([2025]), fit.load_pwhl_shifts([2025]))
    assert (rates["games"], rates["teams"]) == (5, 6)
    # 10.05 and 1.69 on these games, 5.89 and 1.92 over two seasons. With the strength of the shift chart the
    # seasons' power play came out at 2.97
    assert rates["pp"] > 2 * rates["ev"] > 0


def test_a_season_without_a_pool_fails_the_fit(games, monkeypatch, capsys) -> None:
    """One game has nobody below the 38 regulars of its two teams."""
    for name in ("load_pwhl_pbp", "load_pwhl_shifts"):
        one = getattr(fit, name)([2025]).filter(pl.col("game_id") == 106)
        monkeypatch.setattr(fit, name, lambda seasons, one=one: one)
    assert fit.main(["--seasons", "2025"]) == 1
    message = capsys.readouterr().err
    assert "2025: no rate or no replacement pool" in message and "'pool': 0" in message
