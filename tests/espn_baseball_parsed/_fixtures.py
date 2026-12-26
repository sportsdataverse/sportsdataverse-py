"""Offline ESPN responses and baseballr output for the parsed ESPN baseball parity tests.

``tests/fixtures/espn_baseball_parsed/urls.json`` maps a request (its URL keyed by
:func:`url_key`) to a gzipped ESPN body under ``espn/``; ``record_r.R`` answers baseballr's
requests from the same map, so both languages parse the same bytes. ``r/`` holds baseballr's
output for each call. See the fixture README.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, urlsplit

import polars as pl
import pytest

from sportsdataverse.errors import AssetFetchError, NoDataError

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "espn_baseball_parsed"

#: The parity games (ESPN event ids): a regular-season, a postseason and an extra-inning game per
#: league, plus a college game ESPN keeps no box score or plays for.
MLB_GAMES = {"regular": 401569534, "postseason": 401701044, "extra": 401569560}
COLLEGE_GAMES = {"regular": 401632269, "postseason": 401675653, "extra": 401628775, "sparse": 401627878}


def url_key(url: str) -> str:
    """The fixture key of a URL: no scheme, no ``lang`` / ``region``, the other parameters sorted.

    The same key ``record_r.R``'s ``url_key()`` builds.
    """
    parts = urlsplit(url if "://" in url else f"https://{url}")
    path = (parts.netloc + parts.path).rstrip("/")
    query = sorted(f"{k}={v}" for k, v in parse_qsl(parts.query, keep_blank_values=True) if k not in ("lang", "region"))
    return f"{path}?{'&'.join(query)}" if query else path


def _urls() -> dict[str, dict[str, Any]]:
    return json.loads((FIXTURES / "urls.json").read_text(encoding="utf-8"))


def payload(url: str) -> Any:
    """The committed ESPN body for ``url``; a recorded error status raises what a live download raises."""
    hit = _urls()[url_key(url)]
    if hit["status"] == 404:
        raise NoDataError(f"HTTP 404 for {url}")
    if hit["status"] >= 400:
        raise AssetFetchError(f"HTTP {hit['status']} for {url}")
    with gzip.open(FIXTURES / "espn" / hit["file"], "rt", encoding="utf-8") as fh:
        return json.load(fh)


def summary_payload(league: str, game_id: int) -> dict[str, Any]:
    slug = {"mlb": "mlb", "college_baseball": "college-baseball"}[league]
    return payload(f"site.api.espn.com/apis/site/v2/sports/baseball/{slug}/summary?event={game_id}")


def r_output(stem: str) -> pl.DataFrame | None:
    """baseballr's output for one recorded call; None when baseballr returned ``NULL``."""
    if (FIXTURES / "r" / f"{stem}.null").exists():
        return None
    return pl.read_parquet(FIXTURES / "r" / f"{stem}.parquet")


@pytest.fixture
def offline_espn(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Answer every ESPN request of the parsed baseball functions from the committed fixtures.

    Returns the list of requested URLs, so a test can assert how many requests a call made.
    """
    from sportsdataverse.baseball import _espn_baseball_parsed

    seen: list[str] = []

    def fake(url: str, **kwargs: Any) -> Any:
        seen.append(url)
        return payload(url)

    monkeypatch.setattr(_espn_baseball_parsed, "_espn_json", fake)
    return seen


def assert_matches_r(py: pl.DataFrame, r: pl.DataFrame, *, skip: tuple[str, ...] = ()) -> None:
    """Same column names in the same order, and equal values column by column.

    sdv-py's ids are Int64 where baseballr's are R integers (Int32), so each Python column is
    compared after a cast to the R column's dtype; ``skip`` names columns asserted separately
    because baseballr gets them wrong.
    """
    assert py.columns == r.columns
    assert py.height == r.height
    for col in r.columns:
        if col in skip:
            continue
        got = py[col] if py[col].dtype == r[col].dtype else py[col].cast(r[col].dtype)
        assert got.equals(r[col], check_names=False), f"{col}: {got.to_list()[:5]} != {r[col].to_list()[:5]}"
