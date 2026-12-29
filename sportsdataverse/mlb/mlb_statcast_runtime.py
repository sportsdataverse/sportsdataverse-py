"""Runtime getter for the generated ``mlb_statcast`` wrappers.

Baseball Savant (``baseballsavant.mlb.com``) is heterogeneous: leaderboards
return **CSV** when called with ``csv=true`` (``text/csv``), the per-game feed
``/gf`` and ``/schedule`` return **JSON** (``application/json``), and a couple of
leaderboards (``fielding-run-value``, ``statcast-park-factors``) return **HTML**
with the data embedded in a ``<script>`` blob even with ``csv=true``.

The shared no-auth runtime (:mod:`sportsdataverse._codegen_runtime`) decodes JSON
only and raises ``AssetFetchError`` on a non-JSON 2xx body, so no CSV/HTML payload
would ever reach its parser. This module supplies a drop-in ``_get`` that
returns the **parsed JSON dict for JSON bodies and the raw text for CSV/HTML
bodies**, so each endpoint's registered parser receives the shape it expects
(``parse_mlb_statcast_leaderboard`` consumes CSV text, ``parse_mlb_statcast_gamefeed``
consumes the JSON dict, the embedded-JSON parser consumes HTML text).

The generated module imports ``_get`` from here because the YAML sets
``getter_module: sportsdataverse.mlb.mlb_statcast_runtime``. Transform helpers
(``bool_str`` etc.) are re-exported so codegen ``runtime_imports`` keep resolving
against this module.
"""

from __future__ import annotations

from typing import Any
from urllib.parse import urlsplit

from sportsdataverse._codegen_runtime import (  # noqa: F401  (re-export for generated imports)
    _as_season_list,
    _check_response,
    _csv,
    _json_body,
    _text_body,
    _transport_errors,
    bool_str,
)
from sportsdataverse.dl_utils import download
from sportsdataverse.errors import AssetFetchError

#: The two leaderboards Savant serves as an HTML page even with ``csv=true`` (their rows sit in a
#: ``const data=[...]`` script blob); from any other endpoint a page is an error or challenge page.
_HTML_PAGES = ("/leaderboard/fielding-run-value", "/leaderboard/statcast-park-factors")

_RANGE = ("season_start", "season_end")
_CAMEL_RANGE = ("seasonStart", "seasonEnd")
#: Boards that do not read the wrappers' ``year`` / ``type`` but the names given here. Savant ignores
#: a name it does not know and answers the CURRENT season (or its default group) with a 200, so the
#: mismatch is silent. Measured 2026-12-15 against each board's page and its CSV, one file per season.
_QUERY_NAMES: dict[str, dict[str, tuple]] = {
    "/leaderboard/baserunning": {"year": _RANGE},
    "/leaderboard/baserunning-run-value": {"year": _RANGE},
    "/leaderboard/basestealing-run-value": {"year": _RANGE},
    "/leaderboard/catcher-blocking": {"year": _RANGE},
    "/leaderboard/catcher-throwing": {"year": _RANGE},
    "/leaderboard/pitch-tempo": {"year": _RANGE},
    "/leaderboard/pitcher-running-game": {"year": _RANGE},
    "/leaderboard/bat-tracking": {"year": _CAMEL_RANGE},
    "/leaderboard/bat-tracking/swing-path-attack-angle": {"year": _CAMEL_RANGE},
    "/leaderboard/catcher-framing": {"year": _CAMEL_RANGE},
    "/leaderboard/catcher-stance": {"year": _CAMEL_RANGE},
    "/leaderboard/fielding-run-value": {"year": _CAMEL_RANGE},
    "/leaderboard/bat-tracking/swing-timing-miss-distance": {"year": ("season[]",)},
    "/leaderboard/pitch-timer-infractions": {"year": ("season",)},
    "/leaderboard/pitcher-arm-angles": {"year": ("season",)},
    "/leaderboard/home-runs": {"type": ("player_type",)},
    "/leaderboard/statcast-year-to-year": {"type": ("group",)},
    "/leaderboard/swing-take": {"type": ("group",)},
}


def _savant_params(path: str, params: dict[str, Any]) -> dict[str, Any]:
    """``params`` under the names the board at ``path`` reads; a name the caller sent itself wins."""
    out = dict(params)
    for ours, theirs in _QUERY_NAMES.get(path, {}).items():
        if ours in out:
            value = out.pop(ours)
            if isinstance(value, (list, tuple, range)):
                raise ValueError(f"{path} takes one {ours} per call, got {value!r}")
            for name in theirs:
                out.setdefault(name, value)
    return out


def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict | list | str:
    """GET ``url`` and return JSON (``dict`` or ``list``) or raw text (``str``).

    Content-type drives the shape: ``application/json`` is parsed to a ``dict`` or ``list``;
    anything else (``text/csv``, ``application/download`` for the search export,
    ``text/html`` for embedded-JSON leaderboards) is returned as the raw response
    text. ``None`` params are stripped, and ``year`` / ``type`` are sent under the names the
    board reads (see ``_QUERY_NAMES``).

    Args:
        url: fully-qualified endpoint URL.
        params: query parameters; ``None`` values are dropped.
        **kwargs: forwarded to :func:`sportsdataverse.dl_utils.download`.

    Returns:
        ``dict`` or ``list`` for JSON responses, ``str`` for CSV/HTML responses.

    Raises:
        NoDataError: Savant answered 404.
        ValueError: Savant answered 400 / 422 -- the request is wrong -- or several seasons were
            asked of a board that takes one (before any request).
        AssetFetchError: any other non-2xx or a connection failure after retries, or
            an empty 200, a JSON-labeled body that does not decode, or an HTML page
            from an endpoint other than the two HTML leaderboards -- its error page is
            not data.
    """
    clean = _savant_params(urlsplit(url).path.rstrip("/"), {k: v for k, v in (params or {}).items() if v is not None})
    with _transport_errors(url):
        resp = download(url=url, params=clean, **kwargs)
    _check_response(resp, url)
    ctype = (resp.headers.get("content-type") or "").lower() if getattr(resp, "headers", None) else ""
    if "json" in ctype:
        # A JSON-labeled body that will not decode is a failed fetch, never text to parse.
        body = _json_body(resp, url)
        if not isinstance(body, (dict, list, str)):
            raise AssetFetchError("Statcast returned an unexpected JSON payload type")
        return body
    # The path itself, not a substring: a query or a longer path naming a page must not allow HTML.
    return _text_body(resp, url, html=urlsplit(url).path.rstrip("/") in _HTML_PAGES)
