"""Hand-written NHL api-web wrappers the codegen URL-builder can't express.

These live alongside the generated :mod:`sportsdataverse.nhl.nhl_api_web`
(``tools/codegen/endpoints/nhl_api_web.yaml``). Functions here use request
shapes the single-URL-builder template can't represent faithfully -- currently
just ``nhl_scoreboard`` (three mutually-exclusive URL forms).
``tests/codegen/test_native_families_cut_over.py`` checks this module imports.
"""

from __future__ import annotations

import sys as _sys
from typing import Dict, Optional

import pandas as _pd
import polars as _pl

from sportsdataverse._codegen_runtime import _json_body, _transport_errors
from sportsdataverse.dl_utils import _DownloadOptionsWithParams, download
from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_scoreboard

if _sys.version_info >= (3, 11):
    from typing import Unpack as _Unpack

_API_WEB_BASE = "https://api-web.nhle.com"

__all__ = ["nhl_scoreboard"]


def nhl_scoreboard(
    date: Optional[str] = None,
    team: Optional[str] = None,
    *,
    return_parsed: bool = True,
    return_as_pandas: bool = False,
    **kwargs: _Unpack[_DownloadOptionsWithParams],
) -> Dict | _pl.DataFrame | _pd.DataFrame:
    """In-game scoreboard payload (renamed from ``nhl_web_scoreboard``).

    Picks among three mutually-exclusive NHL api-web forms (kept hand-written
    because the URL-builder codegen can't represent the 3-way branch):

    * ``GET /v1/scoreboard/{team}/now`` -- team-scoped now (when ``team`` set),
    * ``GET /v1/scoreboard/{date}`` -- league-wide on a date,
    * ``GET /v1/scoreboard/now`` -- league-wide now (both args None).

    Args:
        date: ``YYYY-MM-DD``; ``None`` -> ``/now``. Mutually exclusive with ``team``.
        team: 3-letter abbreviation; takes precedence over ``date``.
        return_parsed: dispatch the raw payload through ``parse_nhl_web_scoreboard``.
        return_as_pandas: with ``return_parsed``, return pandas instead of polars.

    Returns:
        A polars/pandas DataFrame by default; the raw JSON ``Dict`` when
        ``return_parsed=False``.

    Raises:
        NoDataError: api-web answered 404.
        ValueError: api-web answered 400 / 422 -- the request is wrong.
        AssetFetchError: Any other non-2xx or a connection failure after retries, or
            a 2xx whose body is empty (not 204/205) or not JSON.

    Example:
        Quick start::

            nhl_scoreboard(date="2024-03-01")
    """
    if team is not None:
        path = f"/v1/scoreboard/{team}/now"
    else:
        suffix = "now" if date is None else date
        path = f"/v1/scoreboard/{suffix}"
    url = f"{_API_WEB_BASE}{path}"
    with _transport_errors(url):
        resp = download(url=url, **kwargs)
    raw: Dict = _json_body(resp, url)
    if return_parsed:
        return parse_nhl_web_scoreboard(raw, return_as_pandas=return_as_pandas)
    return raw
