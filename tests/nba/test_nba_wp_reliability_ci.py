"""ACC-2026-0341: the in-game WP card's decile CIs (``wp_model_cards.reliability_with_ci``) on real plays.

Fixture: ``tests/fixtures/nba_prediction/nba_play_wp_2026_sample.parquet``, every scored play of the first 40
NBA 2025-26 games in production ``nba.play_wp`` (read 2026-12-15). The CIs must be the calibration table's
own deciles, reproducible, and game-clustered: a resample of plays gives intervals several times narrower,
so a CI no wider than that one means games were not the resampling unit.
"""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest

pytest.importorskip("xgboost")

from sportsdataverse._common.metrics import calibration_table  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location("wp_model_cards", ROOT / "tools/models/nba_prediction/wp_model_cards.py")
if _spec is None or _spec.loader is None:
    raise ImportError("wp_model_cards.py did not load")
cards = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(cards)


@pytest.fixture(scope="module")
def plays() -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    d = pl.read_parquet(ROOT / "tests/fixtures/nba_prediction/nba_play_wp_2026_sample.parquet")
    assert d["game_id"].dtype == pl.Int64 and d["game_id"].n_unique() == 40
    return d["game_id"].to_numpy(), d["y"].to_numpy(), d["home_win_prob"].to_numpy()


def test_point_values_are_the_calibration_table(plays: tuple[np.ndarray, np.ndarray, np.ndarray]) -> None:
    g, y, p = plays
    rows = cards.reliability_with_ci(g, y, p)
    table = calibration_table(y, p, n_bins=10)
    assert [(r["bin_mid"], r["mean_pred"], r["mean_actual"], r["n"]) for r in rows] == [
        (round(a, 4), round(b, 4), round(c, 4), n) for a, b, c, n in table.iter_rows()
    ]
    for r in rows:
        assert r["gap"] == pytest.approx(r["mean_pred"] - r["mean_actual"], abs=2e-4)
        assert r["gap_ci"][0] <= r["gap"] <= r["gap_ci"][1]
        assert r["mean_actual_ci"][0] <= r["mean_actual"] <= r["mean_actual_ci"][1]


def test_cis_are_reproducible(plays: tuple[np.ndarray, np.ndarray, np.ndarray]) -> None:
    g, y, p = plays
    assert cards.reliability_with_ci(g, y, p) == cards.reliability_with_ci(g, y, p)


def test_cis_resample_games_not_plays(plays: tuple[np.ndarray, np.ndarray, np.ndarray]) -> None:
    """Observed 2026-12-15: game-clustered widths are 6.5-12.3x the play-level ones; the gate is 3x."""
    g, y, p = plays
    b = np.floor(np.clip(p, 0.0, 0.9999) * 10).astype(np.int64)
    rng = np.random.default_rng(1)
    checked = 0
    for r in cards.reliability_with_ci(g, y, p):
        yy = y[b == round(r["bin_mid"] * 10 - 0.5)].astype(float)
        means = yy[rng.integers(0, yy.size, (400, yy.size))].mean(axis=1)
        play_width = np.percentile(means, 97.5) - np.percentile(means, 2.5)
        if play_width == 0:  # every play of the decile from games the home team won
            continue
        game_width = r["mean_actual_ci"][1] - r["mean_actual_ci"][0]
        assert game_width >= 3 * play_width, r
        checked += 1
    assert checked >= 8


def test_holdout_only_keeps_the_gate_its_fixture_and_the_ledger(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``evaluate --holdout-only`` replaces ``holdout`` alone; the prior gate, its fixture and the ledger stay put.

    The scoring itself (network + booster) is swapped out: this pins which files the mode may write.
    """
    nba = ROOT / "tools/models/nba_prediction"
    here, fixtures = tmp_path / "here", tmp_path / "fixtures"
    here.mkdir()
    fixtures.mkdir()
    for name in ("in_game_wp_nba_card_metrics.json", "in_game_wp_nba_holdout.json"):
        (here / name).write_bytes((nba / name).read_bytes())
    gate_fixture = ROOT / "tests/fixtures/nba_prediction/nba_rated_prior_games.parquet"
    (fixtures / gate_fixture.name).write_bytes(gate_fixture.read_bytes())
    ledger = ROOT / "tools/models/model_ledger.json"
    before = {
        "fixture": (fixtures / gate_fixture.name).read_bytes(),
        "ledger": ledger.read_bytes(),
        "metrics": json.loads((here / "in_game_wp_nba_card_metrics.json").read_text(encoding="utf-8")),
    }
    monkeypatch.setattr(cards, "HERE", here)
    monkeypatch.setattr(cards, "FIXTURE_DIR", fixtures)
    monkeypatch.setattr(cards, "season_pbp", lambda lg, season: pl.DataFrame({"season": [season]}))
    monkeypatch.setattr(cards, "season_games", lambda lg, season, pbp, cache: pl.DataFrame({"season": [season]}))
    monkeypatch.setattr(cards, "serve", lambda lg, pbp, games, *, rated, withhold_line: (rated, withhold_line))
    monkeypatch.setattr(cards, "card_metrics", lambda lg, scored: {"rescored": list(scored)})
    monkeypatch.setattr(cards, "prior_probs", lambda *a, **k: pytest.fail("holdout-only scored the prior gate"))
    monkeypatch.setattr(cards, "scoring_commit", lambda: {"scored_on": "2099-01-01", "commit": "0123456789a"})

    report = cards.evaluate("nba", tmp_path / "cache", holdout_only=True)

    assert (fixtures / gate_fixture.name).read_bytes() == before["fixture"]
    assert ledger.read_bytes() == before["ledger"]
    for key in ("prior_gate", "prior_gate_by_season", "prior_gate_scored_on", "prior_gate_commit", "xgboost_version"):
        assert report[key] == before["metrics"][key], key
    assert report["holdout"]["line_or_hfa"] == {"rescored": [False, False]}
    assert (report["holdout_scored_on"], report["holdout_commit"]) == ("2099-01-01", "0123456789a")

    # a fit report that changed since the gate was scored is refused, with a raise that survives -O
    fitted = json.loads((here / "in_game_wp_nba_holdout.json").read_text(encoding="utf-8"))
    (here / "in_game_wp_nba_holdout.json").write_text(json.dumps(fitted | {"rounds": -1}), encoding="utf-8")
    with pytest.raises(RuntimeError, match="new fit report"):
        cards.evaluate("nba", tmp_path / "cache", holdout_only=True)
