"""Replay unchanged release bytes through the HTTP and table boundaries."""

from __future__ import annotations

import gzip
import io
import json
import urllib.request
from pathlib import Path

import pandas as pd
import polars as pl
import pytest
import requests
from polars.testing import assert_frame_equal

from sportsdataverse import _codegen_runtime as runtime
from sportsdataverse import cache
from sportsdataverse.dl_utils import download

FIX = Path(__file__).parent / "fixtures"


def _serve(monkeypatch, content, media_type):
    calls = []
    cached = {}

    def get(self, url, **kwargs):
        calls.append(url)
        response = requests.Response()
        response.status_code = 200
        response.url = url
        response.headers["Content-Type"] = media_type
        response._content = content
        return response

    monkeypatch.setattr(requests.Session, "get", get)
    monkeypatch.setattr(cache, "_MODE", "memory")
    monkeypatch.setattr(cache, "_MEMORY_CACHE", cached)
    return calls, cached


def _same_table(actual, expected):
    assert_frame_equal(actual, expected)
    converted = runtime._as_pandas(actual)
    pd.testing.assert_frame_equal(converted, runtime._as_pandas(expected))
    assert_frame_equal(pl.from_pandas(converted), expected, check_dtypes=False)


@pytest.mark.parametrize("compressed", [False, True])
def test_csv_reader_preserves_original_bytes_and_options(monkeypatch, compressed):
    gz = (FIX / "lahman/AllstarFull.csv.gz").read_bytes()
    content = gz if compressed else gzip.decompress(gz)
    expected = pl.read_csv(io.BytesIO(gzip.decompress(gz)), n_rows=20)
    calls, cached = _serve(monkeypatch, content, "application/gzip" if compressed else "text/csv")
    url = "https://example.org/allstar.csv" + (".gz" if compressed else "")
    for _ in range(2):
        _same_table(runtime._fetch_csv(url, n_rows=20), expected)
    assert calls == [url, url]
    assert not cached


def test_parquet_reader_and_metadata_fallback_preserve_the_capture(monkeypatch):
    original = FIX / "espn/basketball_pbp/release_mbb_2024_401574445.parquet"
    content = original.read_bytes()
    expected = pl.read_parquet(original, use_pyarrow=True)
    calls, cached = _serve(monkeypatch, content, "application/octet-stream")
    url = "https://example.org/mbb.parquet"
    reads = []

    def read(path, **kwargs):
        reads.append(path)
        return io.BytesIO(content)

    monkeypatch.setattr(urllib.request, "urlopen", read)
    _same_table(runtime._fetch_release_parquet(url), expected)
    assert reads == [url] and calls == []
    _same_table(runtime._read_parquet_stripped_metadata(url), expected)
    assert reads == [url] and calls == [url] and not cached


def test_cache_hit_preserves_a_captured_data_response(monkeypatch):
    raw = (FIX / "hockeytech/pwhl_transactions.json").read_bytes()
    calls, cached = _serve(monkeypatch, raw, "application/json")
    url = "https://example.org/transactions"
    first = download(url, cache_ttl=60)
    second = download(url, cache_ttl=60)
    assert calls == [url]
    assert first.content == raw
    assert second.from_cache
    assert len(cached) == 1
    assert first.json() == second.json() == cache.cache_get(url) == json.loads(raw)
