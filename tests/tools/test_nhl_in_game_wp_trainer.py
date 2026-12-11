"""The NHL in-game WP trainer refuses a pbp file that holds another season's games."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import polars as pl
import pytest

TRAINER = Path(__file__).resolve().parents[2] / "tools" / "models" / "nhl_prediction" / "train_in_game_wp.py"


@pytest.fixture(scope="module")
def trainer():
    spec = importlib.util.spec_from_file_location("train_in_game_wp", TRAINER)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_season_pbp_refuses_a_file_one_season_off(trainer, tmp_path):
    # the local copy's play_by_play_2014.parquet held 2014-15 (ids 2014...), not 2013-14 (ids 2013...)
    pl.DataFrame({"game_id": [2014020001, 2014020002, None]}).write_parquet(tmp_path / "play_by_play_2014.parquet")
    with pytest.raises(ValueError, match="belong to another season"):
        trainer.season_pbp(2014, str(tmp_path))
    pl.DataFrame({"game_id": [2014020001, None]}).write_parquet(tmp_path / "play_by_play_2015.parquet")
    assert trainer.season_pbp(2015, str(tmp_path))["game_id"].to_list() == [2014020001]
