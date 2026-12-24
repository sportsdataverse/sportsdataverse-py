"""Replay recovered fits against captured player and team inputs, with no production writes."""

import importlib
import json
import runpy
import sys
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from tools.models.mbb_player_value.candidate import save_artifact

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize(("prefix", "league"), [("mbb", "mens"), ("wbb", "womens")])
@pytest.mark.parametrize("model", ["transfer", "recruiting"])
def test_recovered_fit(prefix, league, model, tmp_path, monkeypatch):
    data = ROOT / "tests/fixtures" / f"{prefix}_player_value"
    bpm = importlib.import_module("sportsdataverse.mbb.mbb_box_bpm")

    def read(kind):
        def load(seasons, *, league):
            return pl.concat(
                [pl.read_parquet(data / f"{kind}_{year}.parquet") for year in seasons], how="diagonal_relaxed"
            )

        return load

    monkeypatch.setattr(bpm, "aggregate_player_seasons", read("player_seasons"))
    monkeypatch.setattr(bpm, "mbb_team_ratings", read("team_ratings"))
    monkeypatch.setenv("PRED_LEAGUE", league)
    monkeypatch.setattr(sys, "argv", ["fit", str(tmp_path)])
    runpy.run_module(f"tools.models.mbb_player_value.fit_{model}", run_name="__main__")
    name = f"{prefix}_{model}.json"
    fitted = json.loads((tmp_path / name).read_bytes())
    shipped = json.loads((ROOT / "sportsdataverse/mbb/models" / name).read_bytes())
    assert fitted["feature_cols"] == shipped["feature_cols"]
    np.testing.assert_allclose(fitted["coef"], shipped["coef"], atol=1e-9, rtol=0)
    with pytest.raises(FileExistsError):
        save_artifact(f"{prefix}_{model}", fitted)


def test_package_destination_rejected(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["fit", str(ROOT / "sportsdataverse/mbb/models")])
    with pytest.raises(SystemExit):
        save_artifact("mbb_transfer", {})
