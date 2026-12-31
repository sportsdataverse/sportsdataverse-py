"""``load_source_pbp`` on real rows of the ``source_*_pbp`` releases."""

from pathlib import Path

import pandas as pd
import polars as pl
import pytest

import sportsdataverse as sdv
from sportsdataverse import source_pbp
from sportsdataverse.errors import AssetFetchError, SeasonNotFoundError
from sportsdataverse.source_pbp import SOURCE_PBP_FIRST_SEASONS, load_source_pbp
from tests.conftest import skip_if_no_live

FIX = Path(__file__).resolve().parent / "fixtures" / "source_pbp"
BASE = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/"


@pytest.fixture
def urls(monkeypatch):
    asked = []

    def read(url):
        asked.append(url)
        tag, name = url.split("/")[-2:]
        source = tag.removeprefix("source_").removesuffix("_pbp")
        path = FIX / f"{source}_{name.rsplit('_', 1)[1]}"
        return pl.read_parquet(path) if path.exists() else None

    monkeypatch.setattr(source_pbp, "_read_release_parquet", read)
    return asked


def test_seasons_are_combined_by_column_name(urls):
    df = load_source_pbp("espn_wbb", [2004, 2026])
    assert urls == [f"{BASE}source_espn_wbb_pbp/play_by_play_{s}.parquet" for s in (2004, 2026)]
    old, new = (pl.read_parquet(FIX / f"espn_wbb_{s}.parquet") for s in (2004, 2026))
    assert set(new.columns) - set(old.columns)  # the seasons really differ
    assert df.columns[:2] == ["season", "source_game_id"]
    assert set(df.columns) == {"season"} | set(old.columns) | set(new.columns)
    assert df.schema["season"] == pl.Int64 and df.schema["source_game_id"] == pl.String
    # Every source value arrives as published, in the source's order; what 2004 lacks is null.
    assert df.filter(season=2004).select(old.columns).equals(old)
    assert df.filter(season=2026).select(new.columns).equals(new)
    lacks = [c for c in new.columns if c not in old.columns]
    assert all(n == old.height for n in df.filter(season=2004).select(lacks).null_count().row(0))


def test_a_column_whose_type_changes_between_seasons_still_combines(monkeypatch):
    """A source can turn a number into text: the real 2026 file, with one whole-number column stored as text."""
    old, new = (pl.read_parquet(FIX / f"espn_wbb_{s}.parquet") for s in (2004, 2026))
    column = next(c for c in old.columns if old.schema[c].is_integer() and c in new.columns and old[c].count())
    files = {"2004": old, "2026": new.with_columns(pl.col(column).cast(pl.String))}
    monkeypatch.setattr(source_pbp, "_read_release_parquet", lambda url: files[url[-12:-8]])
    df = load_source_pbp("espn_wbb", [2004, 2026])
    assert df.schema[column] == pl.String
    assert df.filter(season=2004)[column].to_list() == old[column].cast(pl.String).to_list()
    assert df.filter(season=2026)[column].to_list() == files["2026"][column].to_list()


def test_a_season_asked_for_twice_is_read_once(urls):
    twice = load_source_pbp("espn_wbb", [2004, 2004])
    assert len(urls) == 1 and twice.equals(load_source_pbp("espn_wbb", 2004))


def test_a_season_without_a_file_is_skipped_with_a_warning(urls):
    with pytest.warns(UserWarning, match=r"load_source_pbp\(espn_mbb\): no data for season\(s\) \[2004, 2005\]"):
        df = load_source_pbp("espn_mbb", range(2003, 2006))
    assert df["season"].unique().to_list() == [2003]
    with pytest.warns(UserWarning, match="no data"):
        assert load_source_pbp("espn_mbb", 2004).shape == (0, 0)


def test_bad_arguments_raise_before_any_request(urls):
    with pytest.raises(ValueError, match="unknown source 'espn_xfl'"):
        load_source_pbp("espn_xfl", 2024)
    with pytest.raises(SeasonNotFoundError, match="nhl starts in 2010"):
        load_source_pbp("nhl", [2009, 2010])
    assert urls == []


def test_the_first_seasons_are_the_releases():
    """Each release's first file on 2026-12-30."""
    assert SOURCE_PBP_FIRST_SEASONS == {
        **{"espn_cfb": 2001, "espn_nfl": 2001, "espn_nba": 2002, "espn_wnba": 2002, "espn_mbb": 2003, "espn_wbb": 2004},
        **{"ncaa_mbb": 2010, "ncaa_wbb": 2010, "ncaa_baseball": 2012, "ncaa_mfb": 2013},
        **{"mlb_stats_api": 1988, "nba_stats": 1997, "wnba_stats": 1997, "nfl_com": 1999, "nhl": 2010, "pwhl": 2024},
    }


def test_whole_numbers_beside_text_do_not_gain_a_decimal(monkeypatch):
    seasons = {
        2025: pl.DataFrame({"player": [123.0, None], "clock": [1.5, 2.0], "x": [1.0, 2.5]}),
        2026: pl.DataFrame({"player": ["123"], "clock": ["2.0"], "x": [3.0]}),
    }
    monkeypatch.setattr(source_pbp, "_read_release_parquet", lambda url: seasons[int(url[-12:-8])])
    df = load_source_pbp("espn_wbb", [2025, 2026])
    assert df["player"].to_list() == ["123", None, "123"]
    assert df["clock"].to_list() == ["1.5", "2.0", "2.0"]  # not whole numbers: left as they are
    assert df["x"].dtype == pl.Float64


def test_a_failed_fetch_is_an_error_not_a_missing_season(monkeypatch):
    def refused(url):
        raise AssetFetchError(f"{url}: HTTP 403")

    monkeypatch.setattr(source_pbp, "_read_release_parquet", refused)
    with pytest.raises(AssetFetchError, match="403"):
        load_source_pbp("espn_wbb", 2026)


def test_pandas_keeps_whole_numbers(urls):
    df = load_source_pbp("espn_wbb", [2004, 2026], return_as_pandas=True)
    assert isinstance(df, pd.DataFrame)
    want = load_source_pbp("espn_wbb", [2004, 2026])
    assert list(df.columns) == want.columns and len(df) == want.height
    ints = [c for c, t in want.schema.items() if t == pl.Int64]
    assert ints and all("int64" in str(df[c].dtype).lower() for c in ints)


def test_it_is_exported_at_the_top_level():
    assert sdv.load_source_pbp is load_source_pbp


@skip_if_no_live
@pytest.mark.parametrize("source", ["pwhl", "espn_wbb", "wnba_stats", "ncaa_mfb", "ncaa_baseball"])
def test_first_published_season_loads_live(source):
    df = load_source_pbp(source, SOURCE_PBP_FIRST_SEASONS[source])
    assert df.height > 1000 and df["source_game_id"].null_count() == 0
