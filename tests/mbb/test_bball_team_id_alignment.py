"""Package schedules (ESPN ``home_id`` / ``away_id``, Int32) feed the basketball predict / sim cores.

Real 2023-24 men's results (``tests/fixtures/mbb_prediction``) recast to the shape
``load_mbb_schedule`` ships: integer ids under ESPN's names. Before the boundary cast these
raised a join-key dtype error (predict, SOS) or a KeyError (season sim).
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._common.ratings import align_team_ids
from sportsdataverse.mbb.mbb_game_predict import mbb_predict_games
from sportsdataverse.mbb.mbb_season_sim import mbb_season_sim
from sportsdataverse.mbb.mbb_strength_of_schedule import strength_of_schedule
from sportsdataverse.mbb.mbb_team_ratings import adjust_efficiency, adjust_tempo, raw_game_efficiency

# the fixture season has one zero-turnover box game (401600077), which the ratings drop with a warning
pytestmark = pytest.mark.filterwarnings("ignore:raw_game_efficiency.*0 turnovers:UserWarning")

FIX = Path(__file__).parents[1] / "fixtures" / "mbb_prediction"


@pytest.fixture(scope="module")
def results() -> pl.DataFrame:
    return pl.read_parquet(FIX / "results_2024.parquet")


@pytest.fixture(scope="module")
def ratings(results: pl.DataFrame) -> pl.DataFrame:
    eff = raw_game_efficiency(results, pl.read_parquet(FIX / "team_box_2024.parquet"))
    rated = adjust_efficiency(eff).join(adjust_tempo(eff), on=["season", "team_id"], validate="1:1")
    return rated.with_columns(pl.col("adj_em").rank(method="dense", descending=True).cast(pl.Int64).alias("rank"))


@pytest.fixture(scope="module")
def espn_shaped(results: pl.DataFrame) -> pl.DataFrame:
    return results.rename({"home_team_id": "home_id", "away_team_id": "away_id"}).with_columns(
        pl.col("home_id", "away_id").cast(pl.Int32)
    )


def test_predict_games_on_the_package_schedule_shape(
    results: pl.DataFrame, ratings: pl.DataFrame, espn_shaped: pl.DataFrame
) -> None:
    text = mbb_predict_games(results, ratings)
    ints = mbb_predict_games(espn_shaped, ratings)
    assert ints["home_team_id"].dtype == pl.Utf8
    assert ints["home_win_prob"].is_not_null().sum() == text["home_win_prob"].is_not_null().sum() > 6000
    assert ints["exp_margin"].to_list() == text["exp_margin"].to_list()


def test_strength_of_schedule_on_the_package_schedule_shape(
    results: pl.DataFrame, ratings: pl.DataFrame, espn_shaped: pl.DataFrame
) -> None:
    key = ["season", "team_id"]  # the output's row order follows its group-by, not the input
    ints = strength_of_schedule(espn_shaped, ratings).sort(key)
    assert ints.height > 700
    assert ints.equals(strength_of_schedule(results, ratings).sort(key))


def test_season_sim_on_the_package_schedule_shape(
    results: pl.DataFrame, ratings: pl.DataFrame, espn_shaped: pl.DataFrame
) -> None:
    rated = set(ratings["team_id"].to_list())
    keep = pl.col("home_team_id").is_in(rated) & pl.col("away_team_id").is_in(rated)
    text = results.filter(keep).head(300)
    ints = espn_shaped.filter(pl.col("game_id").is_in(text["game_id"].to_list()))
    a = mbb_season_sim(ratings, text, n_sims=200, seed=7)
    b = mbb_season_sim(ratings, ints, n_sims=200, seed=7)
    assert a.equals(b)


def test_align_team_ids_never_writes_float_text() -> None:
    games = pl.DataFrame({"home_team_id": [401.0, None], "away_team_id": [7.0, 8.0]})
    out = align_team_ids(games, pl.DataFrame({"team_id": ["401"]}), label="t")
    assert out["home_team_id"].to_list() == ["401", None]
    assert out["away_team_id"].to_list() == ["7", "8"]


def test_align_team_ids_needs_the_id_columns() -> None:
    with pytest.raises(ValueError, match="no 'home_team_id'"):
        align_team_ids(pl.DataFrame({"x": [1]}), pl.DataFrame({"team_id": ["1"]}), label="t")


def test_season_sim_refuses_a_null_slot(results: pl.DataFrame, ratings: pl.DataFrame) -> None:
    rated = set(ratings["team_id"].to_list())
    games = results.filter(pl.col("home_team_id").is_in(rated) & pl.col("away_team_id").is_in(rated)).head(20)
    with pytest.raises(ValueError, match="null team id"):
        mbb_season_sim(ratings, games.with_columns(pl.lit(None, dtype=pl.String).alias("away_team_id")), n_sims=10)


def test_align_team_ids_integer_and_float_routes() -> None:
    ints = pl.DataFrame({"team_id": pl.Series([7, 8], dtype=pl.Int64)})
    games = pl.DataFrame({"home_team_id": pl.Series([7], dtype=pl.Int32), "away_team_id": [8.0]})
    out = align_team_ids(games, ints, label="t")
    assert out.schema["home_team_id"] == out.schema["away_team_id"] == pl.Int64
    with pytest.raises(ValueError, match="fractional"):
        align_team_ids(games.with_columns(pl.lit(7.5).alias("away_team_id")), ints, label="t")
    field = pl.DataFrame({"team_id": ["2"]}).with_columns(pl.col("team_id").cast(pl.Categorical))
    out = align_team_ids(field, pl.DataFrame({"team_id": ["2"]}), label="t", cols=("team_id",))
    assert out.schema["team_id"] == pl.String


def test_align_team_ids_refuses_fractional_ids_for_text_ratings_too() -> None:
    games = pl.DataFrame({"home_team_id": [401.5], "away_team_id": [7.0]})
    with pytest.raises(ValueError, match="fractional"):
        align_team_ids(games, pl.DataFrame({"team_id": ["401"]}), label="t")


def test_align_team_ids_refuses_an_all_null_canonical_column_beside_espn_ids() -> None:
    games = pl.DataFrame({"home_team_id": pl.Series([None], dtype=pl.String), "home_id": [52], "away_team_id": ["8"]})
    with pytest.raises(ValueError, match="all null"):
        align_team_ids(games, pl.DataFrame({"team_id": ["52"]}), label="t")
