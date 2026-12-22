"""``cfb_predict_games`` takes the package schedule as ``load_cfb_schedule`` ships it.

The schedule carries ESPN's integer ``home_id`` / ``away_id``; ``cfb_ratings`` emits text
``team_id`` and ``load_cfb_ratings`` Int64. Before the boundary cast every package schedule
failed with a ``KeyError`` on ``home_team_id``; renamed by hand, it still tripped the join-key
dtype assert against ``cfb_ratings``' text ids.
The fixtures are real release rows (``tests/fixtures/cfb_package_schedule/README.md``), served
through the real loaders with only the HTTP read replaced.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

import sportsdataverse.cfb.cfb_loaders as cl
from sportsdataverse.cfb.cfb_game_predict import cfb_predict_games
from sportsdataverse.cfb.cfb_loaders import load_cfb_ratings, load_cfb_schedule
from sportsdataverse.cfb.cfb_resume import _normalize_schedule

# the release ratings carry no prior_off_pace; test_cfb_prediction_backtest asserts that warning
pytestmark = [
    pytest.mark.filterwarnings(r"ignore:cfb_predict_games\x3a ratings frame has no:UserWarning"),
    # This frozen release predates engine stamps; test_cfb_game_predict asserts the warning.
    pytest.mark.filterwarnings(r"ignore:cfb_game_predict\x3a missing ratings_engine:UserWarning"),
]

FIX = Path(__file__).parents[1] / "fixtures" / "cfb_package_schedule"
_ASSETS = {
    "cfb_schedules_2024.parquet": FIX / "schedule_2024_slice.parquet",
    "cfb_ratings_2024.parquet": FIX / "ratings_2024.parquet",
}


@pytest.fixture
def release(monkeypatch: pytest.MonkeyPatch) -> tuple[pl.DataFrame, pl.DataFrame]:
    """The 2024 schedule slice and ratings, read through the package loaders (no network)."""
    monkeypatch.setattr(cl, "_read_release_parquet", lambda url: pl.read_parquet(_ASSETS[url.rsplit("/", 1)[-1]]))
    return load_cfb_schedule(2024), load_cfb_ratings(2024)


def _hand_aligned(schedule: pl.DataFrame, dtype: pl.DataType) -> pl.DataFrame:
    """What a caller had to do before: rename ESPN's columns and cast the ids (integers, so no float text)."""
    return schedule.rename({"home_id": "home_team_id", "away_id": "away_team_id"}).with_columns(
        pl.col("home_team_id", "away_team_id").cast(dtype)
    )


def test_package_schedule_shape_is_what_the_cast_handles(release) -> None:
    schedule, ratings = release
    assert {"home_id", "away_id"} <= set(schedule.columns)
    assert "home_team_id" not in schedule.columns
    assert schedule.schema["home_id"] == schedule.schema["away_id"] == pl.Int64
    assert ratings.schema["team_id"] == pl.Int64  # load_cfb_ratings pins the id
    assert pl.read_parquet(_ASSETS["cfb_ratings_2024.parquet"]).schema["team_id"] == pl.Utf8  # as released


def test_predicts_the_package_schedule_with_loader_ratings(release) -> None:
    schedule, ratings = release
    out = cfb_predict_games(schedule, ratings)
    assert out.height == schedule.height == 55
    assert out.schema["home_team_id"] == out.schema["away_team_id"] == pl.Int64
    assert out["game_id"].to_list() == schedule["game_id"].to_list()
    rated = set(ratings["team_id"].to_list())
    both = out["home_team_id"].is_in(list(rated)) & out["away_team_id"].is_in(list(rated))
    # unrated: one FBS-vs-FCS game (401628410) and one FCS-vs-FCS neutral-site postseason game (401677076)
    assert both.sum() == 53
    assert out.filter(both)["home_win_prob"].is_not_null().all()
    unrated = out.filter(~both)
    assert unrated["exp_margin"].is_null().all() and unrated["home_win_prob"].is_null().all()  # null, not NaN
    assert out.equals(cfb_predict_games(_hand_aligned(schedule, pl.Int64), ratings))


def test_predicts_the_package_schedule_with_text_ratings(release) -> None:
    """``cfb_ratings`` (and the release asset itself) key on text ids: the integers are cast to text."""
    schedule, ratings = release
    text = ratings.with_columns(pl.col("team_id").cast(pl.Utf8))
    out = cfb_predict_games(schedule, text)
    assert out.schema["home_team_id"] == out.schema["away_team_id"] == pl.Utf8
    assert not out["home_team_id"].str.contains(r"\.").any()  # never "123.0"
    assert out["home_win_prob"].is_not_null().sum() == 53
    assert out.equals(cfb_predict_games(_hand_aligned(schedule, pl.Utf8), text))
    ints = cfb_predict_games(schedule, ratings)
    for col in ("exp_margin", "home_win_prob", "exp_total"):
        assert out[col].to_list() == ints[col].to_list()


def test_float_schedule_ids_never_become_float_text(release) -> None:
    """A null-filled concat can turn the ids into floats: 2.0 must still meet the ratings' "2"."""
    schedule, ratings = release
    text = ratings.with_columns(pl.col("team_id").cast(pl.Utf8))
    floats = schedule.with_columns(pl.col("home_id", "away_id").cast(pl.Float64))
    assert cfb_predict_games(floats, text).equals(cfb_predict_games(schedule, text))


def test_resume_schedule_ids_never_become_float_text(release) -> None:
    """cfb_resume keys its schedule on text ids: a float id reads "2", as the integer does."""
    schedule, _ = release
    floats = schedule.with_columns(pl.col("home_id", "away_id").cast(pl.Float64))
    got = _normalize_schedule(floats).select("home_team_id", "away_team_id")
    assert got.equals(_normalize_schedule(schedule).select("home_team_id", "away_team_id"))
    assert got.schema["home_team_id"] == pl.Utf8
    assert not got["home_team_id"].str.contains(r"\.").any()


def test_an_id_with_no_safe_cast_still_refuses(release) -> None:
    schedule, ratings = release
    with pytest.raises(ValueError, match="does not cast"):  # a team name is no integer id
        cfb_predict_games(schedule.with_columns(pl.col("home_team").alias("home_id")), ratings)
    with pytest.raises(ValueError, match="no 'home_team_id' column"):
        cfb_predict_games(schedule.drop("home_id"), ratings)


def test_a_mixed_concat_refuses_instead_of_predicting_nulls(release) -> None:
    """A hand-renamed frame stacked on the loader's leaves home_team_id null on the loader rows."""
    schedule, ratings = release
    renamed = _hand_aligned(schedule.head(20), pl.Int64)
    mixed = pl.concat([renamed, schedule.slice(20)], how="diagonal_relaxed")
    with pytest.raises(ValueError, match=r"'home_team_id' is null on 35 row\(s\) where 'home_id' has an id"):
        cfb_predict_games(mixed, ratings)
