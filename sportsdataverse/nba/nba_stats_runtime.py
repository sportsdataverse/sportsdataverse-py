"""Runtime getter for the nba_stats wrappers.

stats.nba.com silently drops non-browser TLS/JA3 handshakes (plain requests times
out), so the live transport uses curl_cffi with Chrome impersonation. The HTTP call
is injectable (``transport=``) so wrappers/tests stay offline-friendly.
"""

from __future__ import annotations

import os
import time
import warnings
from datetime import date
from typing import Any
from collections.abc import Callable
from urllib.parse import urlparse

from sportsdataverse._codegen_runtime import _JsonData, _json_text, _transport_errors, _wire_text
from sportsdataverse.errors import AssetFetchError, EmptyResponseWarning

__all__ = ["_get", "season_latest_with_data", "stats_headers"]

Transport = Callable[[str, dict, dict, str | None], tuple]


class _DefaultSeason(str):
    """A season a wrapper filled in (not the caller's). ``_get`` re-dates it for the league and endpoint."""


# The month from which the newest season has rows, and how many years after the season's first
# year that month falls, keyed by league, by endpoint (any league) or by "league endpoint".
# Measured on stats.nba.com 2026-10-05: the 2025-26 NBA season opened October 21; the G League
# "Regular Season" (the default SeasonType) ran 2025-12-19 to 2026-03-28, the Tip-Off Tournament
# before it is not in it; the Summer League labeled "2026-27" was played 2026-07-09 to 07-19;
# draft-combine SeasonYear "2026-27" holds the May 2026 combine; G League playoffs (leaguegamelog,
# SeasonType=Playoffs) began 2023-03-28, 2024-04-02, 2025-04-01 and 2026-03-31; NBA All-Star games
# (leaguegamefinder, SeasonType="All Star") 2019-02-17, 2020-02-16, 2022-02-20, 2023-02-19,
# 2024-02-18 (2021's was 03-07), with rows for 2024-25 and 2025-26 too (leaguedashplayerstats); WNBA
# All-Star 2021-07-14 to 2026-07-25 (latest). The G League has no All-Star rows (leaguegamelog
# 2024-25, 2025-26), so its "All Star" stays on its regular rule.
_FIRST_ROWS = {
    "00": (11, 0),  # NBA: tips off late October
    "20": (1, 1),  # G League: regular season from late December
    "15": (8, 0),  # Summer League: July, labeled by its own year
    "10": (6, 0),  # WNBA: tips off mid-May
    "draftcombine": (6, 0),  # the mid-May combine, whichever league asks
    "00 drafthistory": (7, 0),  # the late-June draft
    "10 drafthistory": (5, 0),  # the mid-April draft
    "00 playoffs": (5, 1),  # NBA playoffs and play-in: from mid-April of the season's second year
    "20 playoffs": (5, 1),  # G League playoffs: from late March / early April (2024's began 04-02)
    "10 playoffs": (10, 0),  # WNBA playoffs: from mid-September
    "00 allstar": (3, 1),  # NBA All-Star: mid-February of the season's second year
    "10 allstar": (8, 0),  # WNBA All-Star: mid-to-late July
    # Games not played yet: the season to ask for is the coming one, not the latest one with results.
    "playernextngames": (8, 0),  # NBA and G League: the finished season has none left
    "10 playernextngames": (1, 0),  # WNBA: its season is the calendar year
}


def _latest_season(
    league_id: str = "00", endpoint: str = "", today: date | None = None, season_type: str | None = None
) -> str:
    """The latest season that has rows on ``today``, labeled for ``league_id``.

    ``"2025-26"`` style for the NBA, G League (``"20"``) and Summer League (``"15"``); a year for the
    WNBA (``"10"``) and for ``drafthistory``. ``endpoint`` picks the draft rules,
    ``commonplayoffseries`` or a ``season_type`` of ``Playoffs`` / ``PlayIn`` the playoff rule, and
    ``All Star`` the All-Star rule.
    """
    today = today or date.today()
    if endpoint == "commonplayoffseries" or season_type in ("Playoffs", "PlayIn"):
        endpoint = "playoffs"  # a season's playoffs have rows months after its first games
    elif season_type == "All Star":
        endpoint = "allstar"  # so does its All-Star game
    elif endpoint.startswith("draftcombine"):
        endpoint = "draftcombine"
    month, lag = (
        _FIRST_ROWS.get(f"{league_id} {endpoint}")
        or _FIRST_ROWS.get(endpoint)
        or _FIRST_ROWS.get(league_id, _FIRST_ROWS["00"])
    )
    start = today.year - lag - (today.month < month)
    return str(start) if league_id == "10" or endpoint == "drafthistory" else f"{start}-{str(start + 1)[2:]}"


def season_latest_with_data(season: str | None) -> str:
    """Return ``season`` unchanged, or the latest season that has data when it is ``None``.

    The codegen transform behind every generated ``nba_stats_*`` season argument that hoopR gives a
    season default (stats.nba.com answers most endpoints without one with an empty HTTP 500, and
    the rest with every season summed). It resolves per call, not as a signature default, so a
    long-running process rolls over too. Each league rolls over once its newest season has rows:

    * NBA: from November (``"2025-26"`` until October 2026, ``"2026-27"`` from November 2026).
    * G League (``league_id="20"``): from the January after it tips off, when its regular season
      (from late December) has rows.
    * Summer League (``league_id="15"``): from August. stats.nba.com labels a Summer League by its
      own July, so July 2026's is ``"2026-27"``.
    * Draft combine (``SeasonYear``, read by its leading year), any league: from June.
    * ``drafthistory`` (a year, ``"2026"``): from July, after the late-June draft.
    * Playoffs (``commonplayoffseries``, or ``SeasonType`` ``"Playoffs"`` / ``"PlayIn"`` on any
      endpoint), NBA and G League: from May of the season's second year, once they have started.
    * ``SeasonType`` ``"All Star"``, NBA: from March of the season's second year, after the
      mid-February game. The G League has no All-Star rows and keeps its regular rule.
    * ``playernextngames`` lists games not played yet, so it asks for the coming season: from August for
      the NBA and the G League, from January for the WNBA.

    Until a rollover the previous season is returned. It has data, but for a few weeks after the
    newest season's first games it is not the newest: late October for the NBA, late December for
    the G League, July for the Summer League, late May for the combine, late June for the draft,
    late March to April for the playoffs, late February for the All-Star game. A fixed month table cannot follow a lockout, a CBA delay
    or a pandemic calendar (1998-99, 2011-12, 2020-21); pass ``season`` explicitly then.

    Args:
        season: The caller's season (e.g. ``"2024-25"``), or ``None`` for the latest one with data.
            An explicit ``""`` is returned as-is.

    Returns:
        str: The season label to send as ``Season`` / ``SeasonYear``. The NBA label for ``None``;
        the stats getter re-labels it per league and endpoint.

    Example:
        Quick start::

            from sportsdataverse.nba.nba_stats_runtime import season_latest_with_data
            season_latest_with_data(None)        # "2025-26" in October 2026
            season_latest_with_data("2023-24")   # "2023-24"

        See Also:
            * `hoopR`_ -- companion R package for the same endpoints

        .. _hoopR: https://hoopR.sportsdataverse.org
    """
    return season if season is not None else _DefaultSeason(_latest_season())


def stats_headers(host: str = "stats.nba.com") -> dict:
    """Build browser-mimicking request headers for stats.nba.com / stats.wnba.com.

    The headers satisfy stats.nba.com's JA3/browser-origin checks:
    ``x-nba-stats-token`` and ``x-nba-stats-origin`` are required by the API;
    ``Referer`` and ``Origin`` switch to wnba.com when *host* contains ``"wnba"``.

    Args:
        host: The stats host (e.g. ``"stats.nba.com"`` or ``"stats.wnba.com"``).
            Determines whether NBA or WNBA referrer/origin values are used.

    Returns:
        A dict of HTTP request headers suitable for use with curl_cffi or requests.

    Example:
        Quick start::

            from sportsdataverse.nba.nba_stats_runtime import stats_headers
            h = stats_headers("stats.nba.com")
            print(h["x-nba-stats-token"])  # "true"

        WNBA host::

            h = stats_headers("stats.wnba.com")
            print(h["Referer"])  # "https://www.wnba.com/"
    """
    is_wnba = "wnba" in host
    # No User-Agent: curl_cffi's Chrome impersonation sends one that matches its
    # sec-ch-ua client hints. An explicit Chrome/120 UA against impersonated
    # Chrome 146 (measured with curl_cffi 0.15.0) made the two disagree.
    return {
        "Host": host,
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": "https://www.wnba.com/" if is_wnba else "https://www.nba.com/",
        "Origin": "https://www.wnba.com" if is_wnba else "https://www.nba.com",
        "x-nba-stats-origin": "stats",
        "x-nba-stats-token": "true",
        "Connection": "keep-alive",
    }


def _env_number(name: str, default: str, kind: type) -> Any:
    """``kind(os.environ[name])`` (else ``kind(default)``); a malformed value raises naming the variable (A-L68).

    Raises:
        ValueError: The variable's value does not parse as ``kind``.
    """
    raw = os.environ.get(name, default)
    try:
        return kind(raw)
    except ValueError:
        raise ValueError(f"{name}={raw!r} is not a valid {kind.__name__}") from None


def _curl_transport(
    url: str,
    params: dict,
    headers: dict,
    proxy_url: str | None,
) -> tuple:
    try:
        from curl_cffi import requests as creq
    except ImportError as exc:  # pragma: no cover - exercised only on the live path
        raise ImportError(
            "Live stats.nba.com calls require curl_cffi (stats.nba.com fingerprint-blocks "
            "plain requests). Install with: pip install curl_cffi"
        ) from exc
    proxies = {"http": proxy_url, "https": proxy_url} if proxy_url else None
    # Tunable per-request timeout. stats.nba.com is slow for some historical
    # endpoints (a real gamerotation payload for a 2011-12 game can take ~27s,
    # right at the old hardcoded 30s cliff), so bump SDV_PY_NBA_STATS_TIMEOUT
    # when back-filling old seasons.
    timeout = _env_number("SDV_PY_NBA_STATS_TIMEOUT", "30", float)
    r = creq.get(
        url,
        params=params,
        headers=headers,
        proxies=proxies,
        impersonate="chrome",
        timeout=timeout,
    )
    return r.status_code, r.text


def _normalize_game_id(clean: dict) -> None:
    """Normalize whole-number exports without rounding or truncating a game ID.

    A blank ``GameID`` is sent blank: on the season endpoints that can be narrowed to one game
    (``leaguegamefinder``, ``shotchartdetail``, ...) it means "every game" and is the default.
    """
    value = clean["GameID"]
    if isinstance(value, str):
        import re

        if not value:
            return
        match = re.fullmatch(r"([0-9]{1,10})(?:\.0+)?", value.strip())
        if not match:
            raise ValueError("GameID must be an integer of up to ten digits")
        clean["GameID"] = match[1]
    clean["GameID"] = _wire_text(clean["GameID"]).zfill(10)
    result = clean["GameID"]
    if not result.isascii() or not result.isdecimal() or len(result) != 10:
        raise ValueError("GameID must be an integer of up to ten digits")


def _query_game_id(url: str, params: dict) -> str:
    """Normalize an embedded GameID without re-encoding unrelated URL parameters."""
    from urllib.parse import unquote_plus

    parsed = urlparse(url)
    fields = parsed.query.split("&")
    supplied = "GameID" in params
    for i, field in enumerate(fields):
        name, _, value = field.partition("=")
        if unquote_plus(name) != "GameID":
            continue
        if supplied:
            raise ValueError("GameID must appear only once")
        embedded = {"GameID": unquote_plus(value)}
        _normalize_game_id(embedded)
        fields[i] = "GameID=" + embedded["GameID"]
        supplied = True
    return parsed._replace(query="&".join(fields)).geturl() if supplied else url


def _stats_request(path: str, host: str, params: dict | None) -> tuple[str, str, dict]:
    """Normalize IDs and default seasons before sorting wire parameters."""
    clean: dict = {k: v for k, v in (params or {}).items() if v is not None}
    if "GameID" in clean:
        _normalize_game_id(clean)
    url = path if path.startswith(("http://", "https://")) else f"https://{host}/stats/{path}"
    if "?" in url:
        url = _query_game_id(url, clean)
    parsed = urlparse(url)
    host = parsed.netloc or host
    endpoint = parsed.path.rstrip("/").rsplit("/", 1)[-1]
    league = str(clean.get("LeagueID") or ("10" if "wnba" in host else "00"))
    for key in ("Season", "SeasonYear"):
        if isinstance(clean.get(key), _DefaultSeason):  # a wrapper's default: date it for this request
            clean[key] = _latest_season(league, endpoint, season_type=clean.get("SeasonType"))
    # nba_api sorts query parameters alphabetically before sending -- their
    # source carries the comment "for some reason this matters for some
    # requests". Dict insertion order survives all the way through curl_cffi's
    # query string, so match that canonical order. Free insurance against the
    # order-sensitive endpoints; a no-op for everything else.
    clean = dict(sorted(clean.items()))
    return url, host, clean


def _request_with_retries(
    url: str, clean: dict, _headers: dict, proxy_url: str | None, _transport: Transport
) -> tuple[_JsonData, int, str]:
    """Retry transient errors and empty replies, preserving terminal errors and the final raw status."""
    # Optional retry-with-backoff for the throttle/slowness failure modes.
    # stats.nba.com intermittently hangs (curl timeout), errs or returns a blank /
    # bare ``{}`` body under load for historical endpoints even though the data
    # exists — a retry recovers it. Defaults to 0 retries (a single shot) unless
    # SDV_PY_NBA_STATS_RETRIES is set (back-fill sweeps set it). A 404 (NoDataError)
    # and a 400/422 (ValueError) are answers, never retried.
    retries = _env_number("SDV_PY_NBA_STATS_RETRIES", "0", int)
    backoff = _env_number("SDV_PY_NBA_STATS_BACKOFF", "1.5", float)
    for attempt in range(retries + 1):
        try:
            with _transport_errors(url):
                status, text = _transport(url, clean, _headers, proxy_url)
            payload = _json_text(url, status, text)
        except AssetFetchError:  # 401/403/429/5xx, a blank or non-JSON 2xx, a dead connection
            if attempt == retries:
                raise
        else:
            if payload:  # a valid, non-empty envelope
                return payload, status, text
            if attempt == retries:  # a bare {} (or a 204/205) that outlived the retries
                break
        time.sleep(backoff * (attempt + 1))
    return {}, status, text


def _get(
    path: str,
    params: dict | None = None,
    *,
    host: str = "stats.nba.com",
    headers: dict | None = None,
    transport: Transport | None = None,
    proxy_url: str | None = None,
    **kwargs: Any,
) -> _JsonData:
    """Fetch a stats.nba.com (or stats.wnba.com) endpoint and return parsed JSON.

    Handles the JA3/TLS browser-fingerprint requirement by routing live calls
    through ``curl_cffi`` with Chrome impersonation. The transport is injectable
    so wrappers and tests can run fully offline.

    URL handling (dual bare-path / full-URL):
        - If *path* already starts with ``"http://"`` or ``"https://"``, it is
          used as the request URL with any embedded GameID normalized.
        - Otherwise the URL is built as ``f"https://{host}/stats/{path}"``.

    Args:
        path: Either a bare endpoint name (e.g. ``"leaguedashplayerstats"``) or a
            fully-qualified URL (e.g.
            ``"https://stats.nba.com/stats/leaguedashplayerstats"``).  The codegen
            wrappers pass full URLs; the bare-path form is convenient for ad-hoc use.
        params: Query-string parameters. ``None`` values are stripped before the
            request.  ``GameID`` is zero-padded to 10 characters; a numeric id
            goes through ``int`` first (``22400001.0`` -> ``"0022400001"``).
            A blank ``GameID`` ("every game") is sent blank.
        host: Target host, used only when *path* is a bare endpoint name.
            Defaults to ``"stats.nba.com"``.
        headers: HTTP headers dict.  Defaults to ``stats_headers(host)``.
        transport: Callable with signature
            ``(url, params, headers, proxy_url) -> (status_code, text)``.
            Defaults to ``_curl_transport`` (curl_cffi Chrome impersonation).
        proxy_url: Optional proxy URL forwarded to the transport. When omitted, the
            ``SDV_PY_NBA_STATS_PROXY`` environment variable is used (``http://user:pass@host:port``);
            pass ``""`` to bypass it. The host still needs Chrome impersonation behind any proxy.
        **kwargs: Accepted for forward-compatibility with generated callers; unused.

    Returns:
        Parsed JSON dict. A 2xx with an empty JSON object (or a 204 / 205) returns ``{}`` and
        warns :class:`~sportsdataverse.errors.EmptyResponseWarning`, naming the URL and status;
        silence it with ``warnings.filterwarnings("ignore", category=EmptyResponseWarning)``.

    Raises:
        NoDataError: The host answered HTTP 404.
        ValueError: The host answered HTTP 400 / 422 (the request is wrong), or an
            ``SDV_PY_NBA_STATS_*`` variable is not a number (the error names it).
        AssetFetchError: Any other non-2xx (401 / 403 / 429 / 5xx; stats.nba.com answers a
            missing required ``Season`` with an EMPTY HTTP 500), a 2xx whose body is blank or
            not JSON, or a connection failure, once ``SDV_PY_NBA_STATS_RETRIES`` is spent.
        ImportError: ``curl_cffi`` is not installed (never retried).

    Example:
        Quick start (offline — inject a transport)::

            from sportsdataverse.nba.nba_stats_runtime import _get
            def fake(url, params, headers, proxy_url):
                return 200, '{"resultSets": []}'
            data = _get("leaguedashplayerstats", {"LeagueID": "00"}, transport=fake)

        Full-URL passthrough (codegen wrapper style)::

            data = _get(
                "https://stats.nba.com/stats/leaguedashplayerstats",
                {"LeagueID": "00"},
                transport=fake,
            )
    """
    url, host, clean = _stats_request(path, host, params)

    _transport = transport or _curl_transport
    _headers = headers or stats_headers(host)
    # An explicit proxy_url wins; "" disables the env proxy for this call.
    if proxy_url is None:
        proxy_url = os.environ.get("SDV_PY_NBA_STATS_PROXY") or None

    payload, status, text = _request_with_retries(url, clean, _headers, proxy_url, _transport)
    if payload:
        return payload
    if not text.strip():
        reason = " with an empty body"
    elif status != 200:
        reason = ""
    else:
        reason = " with an empty object"  # a non-JSON body already raised in _json_text
    warnings.warn(
        f"{url} answered HTTP {status}{reason}; returning {{}}. {host} answers this way when a "
        "parameter it needs is missing or invalid (most often Season), and when it throttles.",
        EmptyResponseWarning,
        stacklevel=3 + kwargs.get("_shim_frames", 0),  # the caller, past the WNBA shim's frame
    )
    return {}
