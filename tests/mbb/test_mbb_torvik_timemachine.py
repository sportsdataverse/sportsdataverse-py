"""torvik_ratings_daily on a real slice of the 2025 time-machine bundle (offline), plus one live call."""

from __future__ import annotations

import datetime
import os
from pathlib import Path
from urllib.parse import quote

import polars as pl
import pytest
import requests

from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.mbb import torvik_timemachine as tm
from tests.conftest import skip_if_no_live

FIX = Path(__file__).parents[1] / "fixtures" / "torvik_timemachine" / "2025_team_results_daily_slice.zip"


def _response(body: bytes, status: int = 200, url: str | None = None) -> requests.Response:
    resp = requests.Response()
    resp.status_code = status
    resp._content = body
    resp.url = url or tm._URL.format(year=2025)
    return resp


@pytest.fixture
def bundle(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(tm, "download", lambda url, headers, **kwargs: _response(FIX.read_bytes()))


def test_every_day_with_a_date_column(bundle: None) -> None:
    out = tm.torvik_ratings_daily(2025)
    assert out.shape == (11, 46)  # 12 rows, one left out, one duplicate dropped
    assert out.select("date", "team").is_unique().all()
    assert out.schema["date"] == pl.Date
    assert out["date"].min() == datetime.date(2024, 11, 1)


def test_as_of_keeps_each_teams_latest_row_on_or_before_the_date(bundle: None) -> None:
    out = tm.torvik_ratings_daily(2025, as_of=datetime.date(2025, 2, 1))
    assert sorted(out["team"].to_list()) == ["Auburn", "Duke", "Houston"]
    dates = dict(out.select("team", "date").iter_rows())
    # Duke has no 02-01 row: it keeps its 01-31 rating, the others their 02-01 one
    assert dates == {
        "Auburn": datetime.date(2025, 2, 1),
        "Duke": datetime.date(2025, 1, 31),
        "Houston": datetime.date(2025, 2, 1),
    }
    # the day before picks the 01-31 rows, which differ
    before = tm.torvik_ratings_daily(2025, as_of=datetime.date(2025, 1, 31))
    assert before["date"].unique().to_list() == [datetime.date(2025, 1, 31)]
    with pytest.raises(NoDataError, match="starts 2024-11-01"):
        tm.torvik_ratings_daily(2025, as_of=datetime.date(2024, 10, 1))
    # between two published days: the latest earlier day, one row per team, in rank order
    gap = tm.torvik_ratings_daily(2025, as_of=datetime.date(2025, 3, 1))
    assert sorted(gap["date"].unique().to_list()) == [datetime.date(2025, 1, 31), datetime.date(2025, 2, 1)]
    assert gap.height == 3
    assert gap["rank"].to_list() == sorted(gap["rank"].to_list())
    assert tm.torvik_ratings_daily(2025, as_of=datetime.date(2025, 3, 1), return_as_pandas=True).shape == (3, 46)


def test_a_non_zip_answer_a_missing_season_and_an_early_season_raise(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(tm, "download", lambda url, headers, **kwargs: _response(b"<html>outage</html>"))
    with pytest.raises(AssetFetchError, match="zip"):
        tm.torvik_ratings_daily(2025)
    # a season with no bundle redirects to the front page (observed for 2009 and 2031)
    monkeypatch.setattr(
        tm, "download", lambda url, headers, **kwargs: _response(b"<html>", url="https://barttorvik.com/")
    )
    with pytest.raises(NoDataError, match="no time-machine bundle"):
        tm.torvik_ratings_daily(2031)
    with pytest.raises(ValueError, match="starts in 2010"):
        tm.torvik_ratings_daily(2009)


@skip_if_no_live
def test_live_bundle_2025(monkeypatch: pytest.MonkeyPatch) -> None:
    # Hosted CI routes only this public ZIP through the existing US Decodo endpoint.
    # Keep local live runs direct and never expose a proxy to the next test.
    username, password = os.getenv("SDV_TORVIK_USER"), os.getenv("SDV_TORVIK_PASSWORD")
    if username or password:
        if not (username and password):
            pytest.fail("Incomplete Torvik proxy configuration")
        proxy = f"http://{quote(username, safe='')}:{quote(password, safe='')}@us.decodo.com:10001"
        monkeypatch.setenv("https_proxy", proxy)
    out = tm.torvik_ratings_daily(2025)
    assert out.height > 50_000 and out.width == 46
    peak = out.group_by("date").len()["len"].max()
    assert peak == 364
    if summary := os.getenv("GITHUB_STEP_SUMMARY"):
        route = "Decodo" if username else "direct"
        with open(summary, "a", encoding="utf-8") as stream:
            print(
                f"Torvik 2025 ({route}) parsed {out.height} rows, {out.width} columns, peak {peak} teams.", file=stream
            )


def test_a_corrupt_zip_is_a_fetch_error(monkeypatch: pytest.MonkeyPatch) -> None:
    truncated = FIX.read_bytes()[:200]  # starts with PK, cut short: a half-written file
    monkeypatch.setattr(tm, "download", lambda url, headers, **kwargs: _response(truncated))
    with pytest.raises(AssetFetchError, match="readable zip"):
        tm.torvik_ratings_daily(2025)


def test_a_redirected_zip_is_still_read(monkeypatch: pytest.MonkeyPatch) -> None:
    # a bundle served from another URL (a CDN, a query string) is a bundle, not a missing season
    monkeypatch.setattr(
        tm,
        "download",
        lambda url, headers, **kwargs: _response(FIX.read_bytes(), url=tm._URL.format(year=2025) + "?v=2"),
    )
    assert tm.torvik_ratings_daily(2025).height == 11


@pytest.mark.parametrize("cache", [None, "Error from cloudfront"])
def test_bundle_denial_is_not_retried_or_treated_as_a_missing_season(
    monkeypatch: pytest.MonkeyPatch, cache: str | None
) -> None:
    # Recorded error excerpt from the scheduled run 50501209224.
    denied = _response(
        b'<!DOCTYPE HTML PUBLIC "-//W3C//DTD HTML 4.01 Transitional//EN" "http://www.w3.org/TR/html4/loose.dtd"> <HTML><HEAD><META HTTP-EQUIV="Content-Type" CONTENT="text/html; charset=iso-8859-1"> <TITLE>ERROR',
        status=403,
        url=tm._URL.format(year=2025) + "?token=private",
    )
    denied.headers["Content-Type"] = "text/html; charset=iso-8859-1"

    if cache:
        denied.headers["X-Cache"] = cache
    calls = []

    def respond(session, url, **kwargs):
        calls.append(url)
        return denied

    monkeypatch.setattr(requests.Session, "get", respond)
    assert {408, 429, 500, 502, 503, 504} <= tm._BUNDLE_RETRIES
    with pytest.raises(AssetFetchError, match=r"barttorvik\.com answered HTTP 403") as error:
        tm.torvik_ratings_daily(2025)
    assert calls == [tm._URL.format(year=2025)]
    message = str(error.value)
    assert "content-type=text/html" in message and f"cache={cache or 'unknown'}" in message
    assert "private" not in message and "<HTML>" not in message
