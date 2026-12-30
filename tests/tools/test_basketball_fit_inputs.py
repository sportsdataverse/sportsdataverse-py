"""Exercise the offline calibration inputs against the same extracts used by production readers."""

from pathlib import Path

import numpy as np
import polars as pl
from sklearn.ensemble import HistGradientBoostingClassifier
from threadpoolctl import threadpool_limits

from sportsdataverse.nba.nba_possession_flags import TWO_FOR_ONE_GO_FLOOR
from sportsdataverse.nba.nba_projected_box import (
    _final_reports,
    _play_inputs,
    _play_model,
    _player_games,
    _regular_season,
    _rotation,
)
from tools import fit_ncaa_rapm_lambda
from tools.models import nba_two_for_one_window
from tools.models.nba_projected_box.train_play_chance import trees

ROOT = Path(__file__).resolve().parents[2]


def test_rapm_grid_uses_held_out_possessions(monkeypatch, capsys):
    captured = ROOT / "tests/fixtures/cbb_blended_rating"

    def captured_file(root, league, dataset, season=None):
        return captured / f"{dataset}_{season}.parquet"

    monkeypatch.setattr(fit_ncaa_rapm_lambda, "_data_file", captured_file)
    assert fit_ncaa_rapm_lambda.main(["--league", "mbb", "--season", "2020"]) == 0
    report = capsys.readouterr().out
    assert "12860 resolved possessions" in report
    assert "BEST lambda=2000" in report


def test_window_choice_uses_the_pooled_capture():
    curves = pl.read_csv(ROOT / "tools/models/nba_two_for_one_window.csv")
    extra = curves.filter(pl.col("curve") == "extra_by_first_shot")
    assert nba_two_for_one_window.pick_floor(extra) == TWO_FOR_ONE_GO_FLOOR


def test_tree_export_matches_shipped_archive(tmp_path):
    fixtures = ROOT / "tests/fixtures/nba_projected_box"
    logs = _regular_season(pl.read_parquet(fixtures / "game_logs.parquet"))
    reports = _final_reports(pl.read_parquet(fixtures / "injury_report.parquet"))
    rows = _rotation(_player_games(logs, {}, reports, []))
    model = HistGradientBoostingClassifier(max_iter=2, random_state=0)
    with threadpool_limits(limits=1):
        model.fit(_play_inputs(rows), rows["actual_min"].is_not_null().to_numpy())
    destination = tmp_path / "chance.npz"
    np.savez_compressed(destination, **trees(model))
    shipped = _play_model()
    with np.load(destination, allow_pickle=False) as exported:
        assert set(exported.files) == set(shipped)
        assert all(exported[name].dtype == ref.dtype for name, ref in shipped.items())
        nodes = np.concatenate([stage[0].nodes for stage in model._predictors])
        np.testing.assert_array_equal(exported["missing_left"], nodes["missing_go_to_left"])
