"""Hand-written ``f1`` helpers paged over ``offset``: ``f1_laps`` (every lap time of a race) and
``f1_season_results`` (every finish of a season).

Lives in ``f1_extra`` (not ``f1_laps``) so the module never shadows the function of the same
name on ``sportsdataverse.f1``.

``/{season}/{round}/laps.json`` answers at most 100 timing rows per call (``limit``
is clamped to 100 and echoed in ``MRData.limit``), while a race carries ~1,100
(20 drivers x ~57 laps): the generated :func:`sportsdataverse.f1.f1.f1_laps_page`
is one page, this loop is the whole race. ``/{season}/results.json`` pages the same way, at
~480 finishes a season: five requests instead of one per race.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse.errors import AssetFetchError
from sportsdataverse.f1 import f1 as _f1
from sportsdataverse.f1.f1 import _PARSER_COLUMNS, f1_laps_page
from sportsdataverse.f1.f1_parsers import parse_f1_mrdata
from sportsdataverse.soccer._frames import as_output

__all__ = ["f1_laps", "f1_season_results"]

#: The host's page cap; a larger ``limit`` is clamped to this and echoed back.
PAGE_LIMIT = 100
#: Pause between pages, to stay under the 4 requests/second burst limit.
_PAGE_PAUSE_S = 0.25


def _page_size(meta: dict[str, Any], what: str, offset: int) -> int:
    """Accept the provider's clamped page size, but never repeat or rewind a page."""
    limit = str(meta.get("limit", PAGE_LIMIT))
    if not limit.isascii() or not limit.isdecimal() or len(limit) > 10 or int(limit) < 1:
        raise AssetFetchError(f"{what}: invalid page limit at offset {offset}")
    return int(limit)


def _all_pages(fetch: Callable[[dict[str, str]], Any], *, columns: Any, what: str, rows: str) -> pl.DataFrame:
    """Every page of a paged route: ``fetch({"limit", "offset"})`` until ``MRData.total`` rows are read."""
    offset = 0
    frames = []
    while True:
        raw = fetch({"limit": str(PAGE_LIMIT), "offset": str(offset)})
        page = parse_f1_mrdata(raw, columns=columns)
        meta = (raw or {}).get("MRData") or {}
        total = int(meta.get("total") or 0)
        if page.height == 0 and offset < total:
            # a 200 with an empty table midway is a failed fetch, not an empty one
            raise AssetFetchError(f"{what}: empty page at offset {offset} of {total} {rows}")
        frames.append(page)
        if total == 0:
            break
        offset += _page_size(meta, what, offset)
        if offset >= total:
            break
        time.sleep(_PAGE_PAUSE_S)
    return pl.concat(frames, how="diagonal_relaxed")


def f1_laps(
    season: str,
    round: str,  # noqa: A002 -- the Ergast/f1dataR argument name
    *,
    return_as_pandas: bool = False,
    **kwargs: Any,
) -> pl.DataFrame | pd.DataFrame:
    """Lap times of one race: one row per driver per lap (1996+), all pages.

    Endpoint: ``GET https://api.jolpi.ca/ergast/f1/{season}/{round}/laps.json``,
    requested with ``limit=100`` and ``offset`` advanced page by page until
    ``MRData.total`` timings have been read.

    Args:
        season: Four-digit season year, or ``current``.
        round: Round number within the season, or ``last`` / ``next``.
        return_as_pandas: return a pandas DataFrame instead of polars.
        **kwargs: Forwarded to the underlying HTTP getter.

    Returns:
        A polars/pandas DataFrame with the ``laps_page`` columns (``season``,
        ``round``, ``race_*``, ``lap_number``, ``driver_id``, ``position``, ``time``),
        concatenated across pages; zero rows (same columns) when the race has no lap
        data (before 1996, or a round not yet run).

    Raises:
        sportsdataverse.errors.NoDataError: the Jolpica API returned 404 (unknown season or round).
        ValueError: The host answered 400 / 422 -- the request is wrong; retrying cannot help.
        AssetFetchError: The fetch failed (a non-2xx answer or a connection failure after retries,
            or an empty or unreadable 200 body), or a page came back empty before ``MRData.total``
            timings were read -- the answer is unknown, not empty.

    Example:
        Quick start::

            from sportsdataverse.f1 import f1_laps

            df = f1_laps(2024, 1)
            print(df.shape)  # (1129, 17) -- 12 requests

        Pipeline next step (one line)::

            import polars as pl

            df.filter(pl.col("driver_id") == "max_verstappen").select("lap_number", "position", "time")

        See Also:
            * `f1dataR`_ - ``load_laps()``, the R twin
            * `FastF1`_ - per-lap timing and telemetry sdv-py does not wrap

        .. _f1dataR: https://scottyd22.github.io/f1dataR/
        .. _FastF1: https://docs.fastf1.dev/

    Notes:
        * Data license CC BY-NC-SA 4.0 (non-commercial, attribution, share-alike): wrap-only,
          never republished as release assets.
        * Rate limit 4 requests/second burst, **500 requests/hour** sustained, per IP and shared
          by every process on the machine. One race is ``ceil(total / 100)`` requests (~12), so a
          24-race season is ~300 of the hourly budget; a multi-season backfill must be paced
          across hours.
    """
    df = _all_pages(
        lambda paging: f1_laps_page(season, round, return_parsed=False, **paging, **kwargs),
        columns=_PARSER_COLUMNS["laps_page"],
        what=f"f1_laps({season!r}, {round!r})",
        rows="timings",
    )
    return as_output(df, return_as_pandas=return_as_pandas)


def f1_season_results(
    season: str,
    *,
    return_as_pandas: bool = False,
    **kwargs: Any,
) -> pl.DataFrame | pd.DataFrame:
    """Every finish of a season: one row per driver per race, all pages.

    Endpoint: ``GET https://api.jolpi.ca/ergast/f1/{season}/results.json``, requested with
    ``limit=100`` and ``offset`` advanced page by page until ``MRData.total`` finishes have been
    read. A season is about five requests, where :func:`sportsdataverse.f1.f1.f1_results` needs one
    per race.

    Args:
        season: Four-digit season year, or ``current``.
        return_as_pandas: return a pandas DataFrame instead of polars.
        **kwargs: Forwarded to the underlying HTTP getter.

    Returns:
        A polars/pandas DataFrame with the ``f1_results`` columns (``season``, ``round``, ``race_*``,
        ``position``, ``points``, ``driver_*``, ``constructor_*``, ...), concatenated across pages;
        zero rows (same columns) when no race of the season has been run.

    Raises:
        sportsdataverse.errors.NoDataError: the Jolpica API returned 404 (unknown season).
        ValueError: The host answered 400 / 422 -- the request is wrong; retrying cannot help.
        AssetFetchError: The fetch failed (a non-2xx answer or a connection failure after retries,
            or an empty or unreadable 200 body), or a page came back empty before ``MRData.total``
            finishes were read -- the answer is unknown, not empty.

    Example:
        Quick start::

            from sportsdataverse.f1 import f1_season_results

            df = f1_season_results(2024)
            print(df.shape)  # 24 races x 20 drivers, 5 requests

        Pipeline next step (one line)::

            df.group_by("driver_id").agg(pl.col("points").cast(pl.Float64).sum()).sort("points", descending=True)

        See Also:
            * `f1dataR`_ - ``load_results()``, the R twin (one race per call)
            * `FastF1`_ - per-lap timing and telemetry sdv-py does not wrap

        .. _f1dataR: https://scottyd22.github.io/f1dataR/
        .. _FastF1: https://docs.fastf1.dev/

    Notes:
        * Data license CC BY-NC-SA 4.0 (non-commercial, attribution, share-alike): wrap-only,
          never republished as release assets.
        * Rate limit 4 requests/second burst, **500 requests/hour** sustained, per IP and shared
          by every process on the machine.
    """
    caller_params = kwargs.pop("params", None) or {}
    df = _all_pages(
        lambda paging: _f1._get(
            f"https://api.jolpi.ca/ergast/f1/{season}/results.json",
            params={**paging, **caller_params},
            **kwargs,
        ),
        columns=_PARSER_COLUMNS["results"],
        what=f"f1_season_results({season!r})",
        rows="finishes",
    )
    if "race_round" in df.columns:
        # one race's body names the round in its envelope; a season's only has it on each race
        df = df.rename({"race_round": "round"}).with_columns(pl.col("round").cast(pl.Int64))
        documented = [column for column in _PARSER_COLUMNS["results"] if column in df.columns]
        df = df.select(*documented, pl.exclude(documented))
    return as_output(df, return_as_pandas=return_as_pandas)
