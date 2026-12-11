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


def test_training_drops_exactly_the_plays_the_scorer_settles(trainer):
    import numpy as np

    from sportsdataverse.nhl.nhl_market import _settle_decided, in_game_features

    states = [
        (period, period_type, clock, home, away)
        for period, period_type in (
            (1, "REGULAR"),
            (3, "REGULAR"),
            (4, "OVERTIME"),
            (4, None),
            (5, "OVERTIME"),
            (5, "SHOOTOUT"),
        )
        for clock in (-5, 0, 1, 600)
        for home, away in ((1, 0), (0, 0), (0, 1))
    ]
    pbp = pl.DataFrame(
        states, schema=["period", "period_type", "game_seconds_remaining", "home_score", "away_score"], orient="row"
    )
    pbp = pbp.with_columns(home_skaters=5, away_skaters=5, home_goalie_in=1, away_goalie_in=1)
    probe = np.full(pbp.height, 0.5)  # a settled play leaves 0.5 for 1 / 0
    settled = _settle_decided(in_game_features(pbp, 0.5), probe) != 0.5
    dropped = pbp.select(trainer.finished()).to_series().to_numpy()
    assert dropped.any() and not dropped.all()
    np.testing.assert_array_equal(dropped, settled)
    assert not dropped[pbp["period_type"].to_numpy() == "SHOOTOUT"].any()  # a shootout row never settles
