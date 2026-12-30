"""Results and goal times for 92 soccer leagues, from Football Charts' open dataset.

The dataset is licensed CC BY 4.0: anyone may use, change and republish it, with credit. The publisher asks for
this citation::

    Devetak, D. (2026). Football Match Results and Goal Timing, 92 Leagues. Zenodo.
    Data by football-charts.com.

It is read from Zenodo when the loader is called, always at its newest version. Only this file is open: the
publisher's API and its other downloads have their own terms and are not read here.
"""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING

import polars as pl

from sportsdataverse._codegen_runtime import _check_response, _json_body, _transport_errors
from sportsdataverse.dl_utils import download
from sportsdataverse.errors import AssetFetchError
from sportsdataverse.soccer._open_csv import _typed_csv

if TYPE_CHECKING:  # pragma: no cover
    import pandas as pd

__all__ = ["load_soccer_football_charts_matches"]

#: The record of all versions; Zenodo answers it with the newest one.
FOOTBALL_CHARTS_RECORD_URL = "https://zenodo.org/api/records/22295583"
FOOTBALL_CHARTS_FILE = "football_charts_matches.csv"
_HEADERS = {"User-Agent": "Mozilla/5.0 (sportsdataverse-py; +https://py.sportsdataverse.org)"}

_I, _F, _S, _D, _T = pl.Int64, pl.Float64, pl.Utf8, pl.Date, pl.Datetime("us", "UTC")

#: Column -> dtype, in the published order.
_SCHEMA: dict[str, pl.DataType] = {
    "league": _S, "league_name": _S, "country": _S, "season": _S, "match_date": _D, "time": _S, "kickoff_utc": _T,
    "home_team": _S, "away_team": _S, "ht_result": _S, "ft_result": _S, "home_goals": _I, "away_goals": _I,
    "total_goals": _I, "result": _S, "first_goal_time": _F, "all_goal_times": _S,
}  # fmt: skip


def _newest_file() -> tuple[str, str]:
    """The newest version's CSV: its download URL and its md5."""
    url = FOOTBALL_CHARTS_RECORD_URL
    with _transport_errors(url):
        resp = download(url, headers=_HEADERS)
    _check_response(resp, url)
    record = _json_body(resp, url)
    try:
        for entry in record.get("files") or []:
            if entry.get("key") == FOOTBALL_CHARTS_FILE:
                return entry["links"]["self"], entry["checksum"].removeprefix("md5:")
    except (AttributeError, KeyError, TypeError) as exc:
        raise AssetFetchError(f"{url}: the record is not in the form Zenodo documents ({exc!r})") from exc
    raise AssetFetchError(f"{url}: the newest version has no {FOOTBALL_CHARTS_FILE}")


def _load(return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame:
    url, md5 = _newest_file()
    with _transport_errors(url):
        resp = download(url, headers=_HEADERS)
    _check_response(resp, url)
    body = resp.content or b""
    if hashlib.md5(body, usedforsecurity=False).hexdigest() != md5:
        raise AssetFetchError(f"{url}: the file does not match the md5 Zenodo lists for it")
    out = _typed_csv(body, url, _SCHEMA, "load_soccer_football_charts_matches")
    return out.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else out


def load_soccer_football_charts_matches(*, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Load full-time and half-time scores and goal minutes for 92 leagues, one row per match.

    The file holds about the three most recent completed seasons of each league (2023 on), first tiers and many
    lower ones. Play-offs decided after extra time or penalties are left out. There are no odds.

    Credit is a condition of the license (CC BY 4.0). The publisher asks for::

        Devetak, D. (2026). Football Match Results and Goal Timing, 92 Leagues. Zenodo.
        Data by football-charts.com.

    Things to know about the 2026.10 version, all left as published:

    - 30 matches appear twice. 28 are play-offs of April and May 2026 between two tiers, listed under both
      leagues (Wolfsburg v Paderborn is in ``germany1`` and ``germany2``): when you add up leagues, keep one row
      per ``match_date``, ``home_team`` and ``away_team``. The other two repeat within a league: Bourg en Bresse
      v Le Puy-en-Velay (2026-02-06), and Werder Bremen II v Hamburger SV II (2026-04-26) with two different
      scores.
    - Nine Primavera 1 matches have a decimal ``first_goal_time``, and seven of those say ``Not found`` in
      ``all_goal_times``.
    - In 78 other matches ``all_goal_times`` has fewer or more minutes than ``total_goals``, and in 57 more with goals it is null.

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame | pd.DataFrame: one row per match, in the file's order.

    Raises:
        NoDataError: If the record or the file is gone (404).
        AssetFetchError: If Zenodo could not be read (a rate limit, a server error, a dropped connection), or the
            file does not match its checksum, is not a CSV, or lacks a column.

    Example:
        Quick start::

            from sportsdataverse.soccer import load_soccer_football_charts_matches
            matches = load_soccer_football_charts_matches()
            print(matches.shape)

        Home, draw and away shares by league::

            import polars as pl
            matches.group_by("league").agg(pl.col("result").value_counts(normalize=True))

    See Also:
        * `Zenodo record`_ -- the dataset, its data dictionary and its license (CC BY 4.0)
        * `Football Charts`_ -- the publisher

    .. _Zenodo record: https://doi.org/10.5281/zenodo.22295583
    .. _Football Charts: https://football-charts.com
    """
    return _load(return_as_pandas)
