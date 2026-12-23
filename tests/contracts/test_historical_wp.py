"""Check serving behavior on a fixed, out-of-training game sample from four releases."""

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from tools.models.historical_wp import FIXTURE, metrics, score


def test_historical_win_probabilities():
    games = pl.read_parquet(FIXTURE)
    assert games["season_type"].unique().to_list() == [2]
    assert games["game_id"].n_unique() == 128
    # The corrected order, not the ESPN array position, is the replay contract.
    actual = metrics(games.reverse())
    expected = pl.read_csv(FIXTURE.with_suffix(".csv"))
    assert_frame_equal(actual, expected, abs_tol=1e-6, rel_tol=0)
    assert (actual["brier"] < actual["prior_brier"]).all()


def test_in_sample_year_is_rejected_before_scoring():
    with pytest.raises(ValueError, match="not held out"):
        score(pl.read_parquet(FIXTURE), "wnba", 2024)
