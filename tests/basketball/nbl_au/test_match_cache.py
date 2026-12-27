"""Cold and warm downloads must carry identical event data through either backend."""

from pathlib import Path
import warnings

import pandas as pd
import polars as pl
import pytest
import requests
from polars.testing import assert_frame_equal

from sportsdataverse import cache
from sportsdataverse.basketball.nbl_au.nbl_rosetta_parsers import parse_nbl_rosetta_match_pbp
from sportsdataverse.dl_utils import download
from sportsdataverse.errors import NoDataError

FIX = Path(__file__).parents[2] / "fixtures"


@pytest.mark.parametrize(
    "name,expected",
    [
        ("match__match_id__live__all--nbl_1979.json", 0),
        ("full/match__pbp_placeholder_player--nbl_2019.json", 9),
        ("full/match__pbp_bare_player--nbl1_2021.json", 8),
        ("full/match__pbp_repeated--wnbl_2016.json", 3),
    ],
)
def test_error_then_real_match(monkeypatch, name, expected):
    # Reproduce a gateway returning an error body with a successful HTTP status.
    raw = (FIX / "nbl_rosetta" / name).read_bytes()
    error = (FIX / "runtime_errors/cbs_napi_404.json").read_bytes()
    calls = []
    cached = {}

    def get(self, url, **kwargs):
        calls.append(url)
        response = requests.Response()
        response.status_code = 200
        response.url = url
        response.headers["Content-Type"] = "application/json"
        response._content = error if len(calls) == 1 else raw
        return response

    monkeypatch.setattr(requests.Session, "get", get)
    monkeypatch.setattr(cache, "_MODE", "memory")
    monkeypatch.setattr(cache, "_MEMORY_CACHE", cached)
    url = "https://example.org/match"
    with pytest.raises(NoDataError):
        download(url, cache_ttl=60)
    assert not cached
    cold = download(url, cache_ttl=60)
    warm = download(url, cache_ttl=60)
    assert calls == [url, url] and len(cached) == 1 and warm.from_cache
    assert cold.content == raw and cold.json() == warm.json()
    with warnings.catch_warnings(record=True) as said:
        warnings.simplefilter("always", UserWarning)
        native = parse_nbl_rosetta_match_pbp(cold.json())
        tabular = parse_nbl_rosetta_match_pbp(warm.json(), return_as_pandas=True)
    assert not [w for w in said if issubclass(w.category, UserWarning)]
    assert isinstance(native, pl.DataFrame) and isinstance(tabular, pd.DataFrame)
    assert native.height == expected
    if "placeholder" in name:
        assert native["player_id"].null_count() == 3
    assert_frame_equal(native, pl.from_pandas(tabular), check_dtypes=False)
