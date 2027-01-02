"""The combining step (``nba_stat_combine``): frozen settings, as-of features, walk-forward fits, the fallback.

Real inputs only (README in ``tests/fixtures/nba_stat_memory``): 23 players' games of 2011-12 and 2012-13, and
the age and height rows of 2012-13.
"""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nba._joint_impact_build import SAME_HEIGHT, same_body, stat_line_on
from sportsdataverse.nba.nba_stat_combine import (
    NBA_STAT_DECAY,
    NBA_STAT_KALMAN,
    CombineInputs,
    combined_stat_line,
    fit_stat_combiner,
)
from sportsdataverse.nba.nba_stat_memory import NBA_STAT_MEMORY, STAT_EXPOSURE, STAT_LINE_COLUMNS, stat_line

_FX = Path(__file__).resolve().parents[1] / "fixtures" / "nba_stat_memory"
_MID = dt.date(2012, 12, 5)


@pytest.fixture(scope="module")
def games() -> pl.DataFrame:
    return pl.read_parquet(_FX / "games_2012_2013_slice.parquet")


@pytest.fixture(scope="module")
def bio() -> pl.DataFrame:
    now = pl.read_parquet(_FX / "bio_2013_slice.parquet").with_columns(season=pl.lit(2013))
    return pl.concat([now.with_columns(pl.col("age") - 1, season=pl.lit(2012)), now])


@pytest.fixture(scope="module")
def inputs(games, bio) -> CombineInputs:
    return CombineInputs(games, bio)


@pytest.fixture(scope="module")
def combiner(inputs):
    return fit_stat_combiner(inputs, 2013, first=2012, min_seasons=1)


def test_the_settings_are_the_fit() -> None:
    """Both forms of every stat are ``fit.json``'s refit on 2007-2013, to four significant digits."""
    fit = json.loads((_FX / "fit.json").read_text())["stats"]
    for form, frozen in {"decay": NBA_STAT_DECAY, "kalman": NBA_STAT_KALMAN}.items():
        assert set(frozen) == set(STAT_EXPOSURE)
        for s, m in frozen.items():
            assert m.form == form
            for k, v in fit[s]["memories"][form].items():
                if k != "form":
                    assert getattr(m, k) == pytest.approx(v, rel=5.1e-4), (form, s, k)


def test_features_read_nothing_from_the_day_on(games, bio, inputs) -> None:
    """Dropping every game from the date on leaves that date's features exactly as they were."""
    before = games.filter(pl.col("game_date") < _MID)
    cut = CombineInputs(before, bio)
    day = (_MID - dt.date(1970, 1, 1)).days
    whole, past = (i.features(i.seq.last_before(_MID), day, 2013) for i in (inputs, cut))
    for s in STAT_EXPOSURE:
        assert whole[s].shape[0] == before["player_id"].n_unique()
        np.testing.assert_allclose(whole[s], past[s], rtol=0, atol=1e-9, err_msg=s)


def test_a_forecast_for_a_later_day_reads_the_games_known_by_then(games, bio, inputs, combiner) -> None:
    """Opening night's forecast made in December is the same with the rest of the season in the table or not."""
    before, opening = games.filter(pl.col("game_date") < _MID), dt.date(2013, 10, 29)
    got = stat_line_on(games, inputs, combiner, opening, 2013, known=_MID)
    want = stat_line_on(before, CombineInputs(before, bio), combiner, opening, 2013)
    assert got["player_id"].to_list() == want["player_id"].to_list()
    for c in STAT_LINE_COLUMNS:
        np.testing.assert_allclose(got[c], want[c], atol=1e-9, err_msg=c)
    later = stat_line_on(games, inputs, combiner, opening, 2013)
    both = later.join(got, on="player_id", suffix="_got")
    assert (both["pts_rel"] - both["pts_rel_got"]).abs().max() > 0.1


def test_the_last_ten_games(games, inputs) -> None:
    """The recent rate is ten games' total over ten games' exposure, and 0 with no exposure at all."""
    pid = games["player_id"].mode().sort()[0]
    own = games.with_row_index("row").filter(pl.col("player_id") == pid)
    at, ten = own["row"][24], own[15:25]
    assert inputs._ten["pts"][at] == pytest.approx(ten["pts_x"].sum() / ten["pts_n"].sum(), rel=1e-9)
    roll = games.select(pl.col("fg3_pct_n").rolling_sum(10, min_samples=1).over("player_id")).to_series().to_numpy()
    empty = roll < 0.5
    assert empty.any()
    assert (inputs._ten["fg3_pct"][empty] == 0).all()


def test_a_combiner_learns_from_earlier_seasons_only(games, bio, inputs, combiner) -> None:
    """Its own season's games change nothing, and too few seasons before it gives none."""
    assert combiner.trained_on == (2012,)
    assert set(combiner.models) == set(STAT_EXPOSURE)
    moved = games.with_columns(pts_x=pl.when(pl.col("season") == 2013).then(99.0).otherwise("pts_x"))
    again = fit_stat_combiner(CombineInputs(moved, bio), 2013, first=2012, min_seasons=1, stats=["pts"])
    day = (_MID - dt.date(1970, 1, 1)).days
    x = inputs.features(inputs.seq.last_before(_MID), day, 2013)
    np.testing.assert_allclose(again.predict(x)["pts"], combiner.predict(x)["pts"], rtol=1e-9)
    assert fit_stat_combiner(inputs, 2013) is None


def test_a_biography_row_is_read_from_its_own_season_on(games, bio, inputs) -> None:
    """Changing 2013's ages and heights leaves every 2012 feature alone, and 2013's reads the new ones."""
    late = pl.col("season") == 2013
    moved = CombineInputs(
        games,
        bio.with_columns(pl.when(late).then(pl.col("age", "height_in") + 5).otherwise(pl.col("age", "height_in"))),
    )
    day = (_MID - dt.date(1970, 1, 1)).days
    rows = inputs.seq.last_before(_MID)
    old, new = (i.features(rows, day, 2012)["pts"] for i in (inputs, moved))
    np.testing.assert_array_equal(old, new)
    assert not np.isnan(old[:, -6:-4]).all(axis=0).any()  # age and height are there to compare
    old, new = (i.features(rows, day, 2013)["pts"][:, -6:-4] for i in (inputs, moved))
    known = ~np.isnan(old)
    np.testing.assert_array_equal(new[known], old[known] + 5)


def test_with_everyones_body_the_same_the_forecasts_read_no_height(games, bio, inputs) -> None:
    """A height-free rating gives everyone one height: the height column is a constant, every other feature is as it
    was, and a combiner fitted on it forecasts whole lines that no listed height can move."""
    same = CombineInputs(games, same_body(bio))
    other = CombineInputs(games, same_body(bio.with_columns(pl.col("height_in") + 5)))
    day, rows = (_MID - dt.date(1970, 1, 1)).days, inputs.seq.last_before(_MID)
    listed, flat = (i.features(rows, day, 2013) for i in (inputs, same))
    for s in STAT_EXPOSURE:
        assert np.ptp(listed[s][:, -5][~np.isnan(listed[s][:, -5])]) > 5  # the real heights differ
        known = ~np.isnan(flat[s][:, -5])  # a player with no biography row yet gets the average: the same number
        assert known.any() and set(flat[s][known, -5]) == {SAME_HEIGHT}
        rest = [i for i in range(flat[s].shape[1]) if i != flat[s].shape[1] - 5]
        np.testing.assert_array_equal(flat[s][:, rest], listed[s][:, rest])
    fitted = [fit_stat_combiner(i, 2013, first=2012, min_seasons=1) for i in (same, other)]
    lines = [combined_stat_line(i, c, _MID, 2013) for i, c in zip((same, other), fitted, strict=True)]
    assert lines[0].null_count().sum_horizontal()[0] == 0
    assert np.isfinite(lines[0].drop("player_id").to_numpy()).all()  # a constant column breaks no scaler or tree
    assert lines[0].equals(lines[1])
    read = combined_stat_line(inputs, fit_stat_combiner(inputs, 2013, first=2012, min_seasons=1), _MID, 2013)
    assert not np.allclose(read["pts_rel"].to_numpy(), lines[0]["pts_rel"].to_numpy())  # with heights it differs


def test_the_line(inputs, combiner) -> None:
    """One row per player seen, the box prior's columns, and shrunk rates that differ from the filter's."""
    line = combined_stat_line(inputs, combiner, _MID, 2013)
    plain = stat_line(inputs.games, NBA_STAT_MEMORY, _MID, 2013)
    assert line.columns == ["player_id", *STAT_LINE_COLUMNS]
    assert line.schema == plain.schema
    assert line["player_id"].to_list() == plain["player_id"].to_list()
    assert line.null_count().sum_horizontal()[0] == 0
    assert not np.allclose(line["pts_rel"].to_numpy(), plain["pts_rel"].to_numpy())
    # Two readings of the same games: every stat's agree in direction, even from one small season of training.
    for c in STAT_LINE_COLUMNS:
        assert np.corrcoef(line[c].to_numpy(), plain[c].to_numpy())[0, 1] > 0.5, c
    assert combined_stat_line(inputs, combiner, _MID, 2013, return_as_pandas=True).shape == line.shape


def test_without_a_combiner_the_line_is_the_filters(inputs) -> None:
    line = combined_stat_line(inputs, None, _MID, 2013)
    assert line.equals(stat_line(inputs.games, NBA_STAT_MEMORY, _MID, 2013))


def test_a_combiner_of_another_season_or_with_a_stat_missing_is_refused(inputs, combiner) -> None:
    with pytest.raises(ValueError, match="for 2013, not 2012"):
        combined_stat_line(inputs, combiner, _MID, 2012)
    part = fit_stat_combiner(inputs, 2013, first=2012, min_seasons=1, stats=["pts"])
    with pytest.raises(ValueError, match="no model for"):
        combined_stat_line(inputs, part, _MID, 2013)


def test_a_stat_without_settings_is_refused(games, bio) -> None:
    with pytest.raises(ValueError, match="no memory for"):
        CombineInputs(games, bio, kalman={k: v for k, v in NBA_STAT_KALMAN.items() if k != "pts"})
