"""Bart Torvik's day-dated T-Rank ratings (the "time machine"): ratings as they stood on a date.

barttorvik.com publishes one bundle per men's season,
``/timemachine/bundles/{year}_team_results_daily.zip``: a single CSV with one row per team
per day (``date`` as ``YYYYMMDD``, then the ``{year}_team_results.csv`` columns: rank, adjoe,
adjde, barthag, records, SOS, WAB, tempo). Seasons 2010 on; the current season is updated
nightly. The individual daily files under ``/timemachine/team_results/`` are no longer served
(the host answers 410 and points to the bundles). There is no women's bundle.

These ratings are the as-of comparison for leak-free men's college basketball backtests. The
bundle is fetched live on each call and is not stored or republished: barttorvik.com states
no terms for redistribution, and its author asks data users to get in touch.

Example:
    Quick start::

        import datetime
        from sportsdataverse.mbb.torvik_timemachine import torvik_ratings_daily

        daily = torvik_ratings_daily(2025)
        before = torvik_ratings_daily(2025, as_of=datetime.date(2025, 2, 1))
"""

from __future__ import annotations

import datetime
import io
import zipfile
import zlib
from typing import Union
from urllib.parse import urlsplit

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas, _check_response, _transport_errors
from sportsdataverse.dl_utils import _RETRYABLE_STATUS, download
from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.mbb.torvik_runtime import _UA

__all__ = ["torvik_ratings_daily"]

_URL = "https://barttorvik.com/timemachine/bundles/{year}_team_results_daily.zip"
# The first season the host bundles.
_FIRST_SEASON = 2010
# A denial from this bundle endpoint has persisted across scheduled runs.
# Keep transient status and connection retries without repeating the denial.
_BUNDLE_RETRIES = _RETRYABLE_STATUS - {403}


def _read_bundle(raw: bytes, url: str) -> pl.DataFrame:
    """The bundle's single CSV as a frame, ``date`` as a ``Date``, one row per (date, team)."""
    if not raw.startswith(b"PK"):  # an empty 200, or the host's text / HTML outage page
        raise AssetFetchError(f"torvik_ratings_daily: {url} did not return a zip archive")
    try:
        with zipfile.ZipFile(io.BytesIO(raw)) as zf:
            csvs = [n for n in zf.namelist() if n.endswith(".csv")]
            if len(csvs) != 1:
                raise AssetFetchError(f"torvik_ratings_daily: {url} holds {len(csvs)} CSV files, expected 1")
            body = zf.read(csvs[0])
    except (zipfile.BadZipFile, zlib.error, EOFError) as err:  # a truncated or half-written file
        raise AssetFetchError(f"torvik_ratings_daily: {url} is not a readable zip: {err}") from err
    df = pl.read_csv(body, infer_schema_length=None)
    if "date" not in df.columns or "team" not in df.columns:
        raise AssetFetchError(f"torvik_ratings_daily: {url} has no date / team columns (got {df.columns[:5]})")
    return df.with_columns(pl.col("date").cast(pl.String).str.to_date("%Y%m%d")).unique(
        ["date", "team"], keep="last", maintain_order=True
    )


def torvik_ratings_daily(
    year: int, *, as_of: datetime.date | None = None, return_as_pandas: bool = False
) -> Union[pl.DataFrame, pd.DataFrame]:
    """Bart Torvik's men's T-Rank ratings for each day the host archived, or as they stood on one date.

    Endpoint: ``GET https://barttorvik.com/timemachine/bundles/{year}_team_results_daily.zip``

    Args:
        year: Season ending year (``2025`` = the 2024-25 season), 2010 on.
        as_of: Keep, for each team, its latest row dated on or before this day (the ratings as
            of that date). Each row keeps its own ``date``: a team with no row on ``as_of`` keeps
            its last earlier rank (2024-25 has every team on every day).
            A day's file already counts that day's games (2024-25: 314 teams are 1-0 or 0-1 on opening
            day, 2024-11-04), so for a leak-free pregame comparison pass the day before the game.
            ``None`` returns every day.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per (``date``, ``team``), or per ``team`` with ``as_of``: ``date`` (``Date``),
        ``rank``, ``team`` (Torvik's team name as of that date, e.g. "Texas A&M Commerce" in
        2024-25 where the final file says "East Texas A&M"; map it with the MBB crosswalk), ``conf``,
        ``record``, ``adjoe`` / ``adjde`` (adjusted offensive / defensive efficiency, points per
        100 possessions) with ranks, ``barthag`` (win probability against an average team) with
        rank, projected wins and losses, the strength-of-schedule columns, ``wab`` and ``adjt``
        (adjusted tempo), as the host publishes them. A bundle covers the days the host
        archived, which need not start at the season's opener (2024-25: 2024-11-01 to
        2025-04-10, every day; 2011-12: from 2012-01-31 only); ``as_of`` before the first one
        raises rather than returning nothing. The last day matches the season's final ratings file
        (:func:`~sportsdataverse.mbb.torvik.torvik_ratings`) on every team's record; the
        efficiencies differ slightly (2024-25: median 0.014, 90th percentile 0.07 points of adjoe)
        because the host recomputes the final file.

    Raises:
        ValueError: ``year`` is before 2010, or the host answered 400 / 422.
        sportsdataverse.errors.NoDataError: No bundle for that season (the host redirects to
            its front page, or answers 404), or ``as_of`` is before the bundle's first day.
        sportsdataverse.errors.AssetFetchError: A connection failure, a 403 / 429 / 5xx, or a
            200 that is not a readable one-CSV zip with ``date`` / ``team`` columns (empty,
            truncated, or the host's outage page).

    Example:
        Quick start::

            import datetime
            from sportsdataverse.mbb.torvik_timemachine import torvik_ratings_daily

            torvik_ratings_daily(2025, as_of=datetime.date(2025, 2, 1)).sort("rank").head()

    See Also:
        * :func:`sportsdataverse.mbb.torvik.torvik_ratings` -- the season's final ratings.
        * `Bart Torvik <https://barttorvik.com/trank-time-machine.php>`_ -- the time machine.
    """
    if year < _FIRST_SEASON:
        raise ValueError(f"torvik_ratings_daily: the time machine starts in {_FIRST_SEASON}, got {year}")
    url = _URL.format(year=year)
    with _transport_errors(url):
        resp = download(url=url, headers={"User-Agent": _UA}, retry_statuses=_BUNDLE_RETRIES)
    if resp is not None and resp.status_code == 403:
        # Redirects can include query tokens. Report only the serving host and response metadata.
        host = urlsplit(resp.url or url).hostname
        mime = resp.headers.get("Content-Type", "unknown").split(";")[0]
        cache = resp.headers.get("X-Cache") or resp.headers.get("CF-Cache-Status") or "unknown"
        raise AssetFetchError(f"torvik_ratings_daily: {host} answered HTTP 403 (content-type={mime}, cache={cache})")
    _check_response(resp, url)
    redirected = bool(getattr(resp, "history", None)) or (getattr(resp, "url", url) or url) != url
    if redirected and not resp.content.startswith(b"PK"):
        # a season with no bundle is redirected to the site's front page, not answered 404
        raise NoDataError(f"torvik_ratings_daily: no time-machine bundle for {year} ({url} redirects)")
    out = _read_bundle(resp.content, url)
    if as_of is not None:
        first = out.get_column("date").min()
        if first is not None and as_of < first:
            raise NoDataError(f"torvik_ratings_daily: the {year} bundle starts {first}; no ratings as of {as_of}")
        out = (
            out.filter(pl.col("date") <= as_of)
            .sort("team", "date")
            .group_by("team", maintain_order=True)
            .last()
            .sort("rank", "team", nulls_last=True)
        )
    return _as_pandas(out) if return_as_pandas else out
