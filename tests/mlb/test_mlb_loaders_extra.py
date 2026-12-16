"""``load_mlb_savant_leaderboard`` on real rows of the ``mlb_savant_<board>`` releases."""

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._codegen_runtime import SeasonNotFoundError
from sportsdataverse.mlb import MLB_SAVANT_BOARDS, load_mlb_savant_leaderboard, mlb_loaders_extra, mlb_statcast
from tests.conftest import skip_if_no_live

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "mlb_savant_loaders"


@pytest.fixture
def urls(monkeypatch):
    asked = []

    def read(url):
        asked.append(url)
        path = FIX / url.rsplit("/", 1)[1]
        return pl.read_parquet(path) if path.exists() else None

    monkeypatch.setattr(mlb_loaders_extra, "_read_release_parquet", read)
    return asked


def test_seasons_are_unioned_with_their_variants(urls):
    df = load_mlb_savant_leaderboard("fielding_run_value", [2016, 2026])
    base = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_savant_fielding_run_value/"
    assert urls == [f"{base}mlb_savant_fielding_run_value_{s}.parquet" for s in (2016, 2026)]
    assert df.group_by("season", "variant").len()["len"].to_list() == [2] * 6
    parts = [pl.read_parquet(FIX / u.rsplit("/", 1)[1]) for u in urls]
    assert set(df.columns) == set(parts[0].columns) | set(parts[1].columns)
    assert df.schema["id"] == pl.Int64
    assert df.filter(season=2016).select(parts[0].columns).equals(parts[0])


def test_a_season_without_a_file_is_skipped_with_a_warning(urls):
    with pytest.warns(UserWarning, match=r"no data for season\(s\) \[2020\]"):
        df = load_mlb_savant_leaderboard("fielding_run_value", [2016, 2020], return_as_pandas=True)
    assert sorted(set(df["season"])) == [2016]
    with pytest.warns(UserWarning, match="no data"):
        assert load_mlb_savant_leaderboard("fielding_run_value", 2020).shape == (0, 0)


def test_bad_arguments_raise_before_any_request(urls):
    with pytest.raises(ValueError, match="unknown board 'nope'"):
        load_mlb_savant_leaderboard("nope", 2024)
    with pytest.raises(SeasonNotFoundError, match="starts in 2016"):
        load_mlb_savant_leaderboard("fielding_run_value", [2015, 2016])
    assert urls == []


def test_every_board_has_its_live_wrapper():
    wrappers = {n for n in mlb_statcast.__all__ if n.startswith("mlb_statcast_leaderboard_")}
    assert {f"mlb_statcast_leaderboard_{b}" for b in MLB_SAVANT_BOARDS} == wrappers - {
        "mlb_statcast_leaderboard_custom"
    }


@skip_if_no_live
@pytest.mark.parametrize("board", sorted(MLB_SAVANT_BOARDS))
def test_first_published_season_loads_live(board):
    first = MLB_SAVANT_BOARDS[board]
    df = load_mlb_savant_leaderboard(board, first)
    assert df.height > 0 and df["season"].unique().to_list() == [first]
