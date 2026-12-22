"""HockeyTech HTTP client: build the JSONP URL, fetch, strip the callback
wrapper, and parse JSON. One retrying, rate-limited entry point shared by every
league family.
"""

from __future__ import annotations

import json
import re
import threading
import time
import urllib.parse
from typing import Any, Dict, Optional, Union

from sportsdataverse._codegen_runtime import _check_status
from sportsdataverse.dl_utils import download
from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.hockeytech._leagues import get_config, resolve_api_key

_UA = "Mozilla/5.0 (compatible; sportsdataverse/hockeytech)"
_CALLBACK_RE = re.compile(r"^[A-Za-z_$][\w.$]*\(")
# The only "source never has this" reply: plain text, HTTP 200 (MJHL gc/gamesummary).
_ACCESS_DENIED_RE = re.compile(r"^\s*Feed type access denied\.?\s*$", re.IGNORECASE)
# Credential query params a transport error can quote back with the request URL.
_CREDENTIAL_QS_RE = re.compile(r"(?i)\b(key|api_?key|access_token|token|password|secret)=[^&\s'\"<>)]+")
_RATE_LIMIT_S = 0.4
_last_request_ts = 0.0
_RATE_LOCK = threading.Lock()  # 4.5 / B-GB-26: two threads must not both read a stale stamp

# League-specific Referer headers. Falls back to no Referer for unknown leagues.
_LEAGUE_REFERER: Dict[str, str] = {
    "pwhl": "https://www.thepwhl.com/",
    "ahl": "https://www.theahl.com/",
    "ohl": "https://www.ontariohockeyleague.com/",
    "whl": "https://www.whl.ca/",
    "qmjhl": "https://www.theqmjhl.ca/",
}


def _strip_jsonp(text: str) -> str:
    """Strip an ``angular.callbacks._N( ... )`` or bare ``( ... )`` JSONP wrapper, and a trailing ``;``."""
    text = text.strip().rstrip(";").rstrip()
    if _CALLBACK_RE.match(text) and text.endswith(")"):
        text = text[text.index("(") + 1 : -1]
    elif text.startswith("(") and text.endswith(")"):
        text = text[1:-1]
    return text.strip()


def _invalid_view_reason(payload: Any) -> Optional[str]:
    """Return a human reason when ``payload`` is a HockeyTech invalid-view sentinel.

    HockeyTech reports an unknown view with **HTTP 200 and an error in the body**,
    so a sentinel response would otherwise parse straight through to a zero-row
    frame; :func:`hockeytech_api` raises on it instead. Two shapes exist:

    - ``modulekit`` / ``gc``: ``{"SiteKit"|"GC": {..., "Undefined": "Undefined Tab <view>"}}``
    - ``statviewfeed``: ``{"error": "InvalidView error: <view>"}``; any non-empty
      top-level ``error`` string is treated the same way (as sportsdataverse-js does).

    Returns ``None`` for any healthy payload.
    """
    if not isinstance(payload, dict):
        return None
    err = payload.get("error")
    if isinstance(err, str) and err:
        return err
    for root in ("SiteKit", "GC"):
        node = payload.get(root)
        if isinstance(node, dict) and node.get("Undefined"):
            return str(node["Undefined"])
    return None


def _redact(text: str, secret: str = "") -> str:
    """Mask the feed key (and any other credential query param) in text that may quote the URL."""
    text = _CREDENTIAL_QS_RE.sub(r"\1=REDACTED", text)
    return text.replace(secret, "REDACTED") if secret else text


def _build_url(league: str, feed: str, view: str, params: Optional[Dict[str, Any]] = None) -> str:
    cfg = get_config(league)
    merged = {
        "feed": feed,
        "key": resolve_api_key(league, view=view),
        "client_code": cfg.client_code,
        "site_id": str(cfg.site_id),
        "lang": "en",
    }
    # The gc feed uses a ``tab`` parameter to select the view; all other feeds
    # (modulekit, statviewfeed, …) use ``view``.
    if feed == "gc":
        merged["tab"] = view
    else:
        merged["view"] = view
    if params:
        merged.update({k: str(v) for k, v in params.items() if v is not None})
    return cfg.base_url + "?" + urllib.parse.urlencode(merged)


def _parse_body(text: str, where: str, key: str) -> Union[Dict[str, Any], list]:
    """The feed's JSON (JSONP stripped); an empty, unparseable or scalar body is a failed fetch."""
    try:
        payload, parsed = json.loads(_strip_jsonp(text)), True
    except ValueError:  # its .doc is the whole body (key included): never chain it
        payload, parsed = None, False
    if not parsed:
        raise AssetFetchError(f"{where}: empty or unparseable body {_redact(text[:80], key)!r}")
    if not isinstance(payload, (dict, list)):  # a 2xx ``null`` / number is not a feed answer
        raise AssetFetchError(f"{where}: answered a JSON {type(payload).__name__}, not an object or array")
    return payload


def hockeytech_api(
    league: str,
    feed: str,
    view: str,
    params: Optional[Dict[str, Any]] = None,
    *,
    timeout: int = 30,
    max_retries: int = 3,
    **kwargs: object,
) -> Union[Dict[str, Any], list]:
    """Fetch and parse one HockeyTech feed call: the chokepoint every league family requests through.

    Adds the league's key, ``client_code`` and ``site_id``, strips the JSONP wrapper,
    and spaces the calls this process starts by at least the client's rate-limit
    interval (retries inside one call are not spaced). The key never appears in an
    error message.

    Args:
        league: HockeyTech league code (``"pwhl"``, ``"ahl"``, ``"echl"``, ...).
        feed: The feed name: ``"modulekit"``, ``"gc"`` or ``"statviewfeed"``.
        view: The view within the feed (``"seasons"``, ``"schedule"``, ``"gamesummary"``,
            ``"gameCenterPlayByPlay"``, ...). The ``gc`` feed sends it as ``tab=``, the
            others as ``view=``.
        params: Extra query parameters (``{"season_id": 5}``, ``{"game_id": 2}``). A
            ``None`` value is dropped.
        timeout: Seconds to wait for each response.
        max_retries: Retries on a transport error or a retryable status.
        **kwargs: Accepted for compatibility and ignored.

    Returns:
        dict or list: The parsed JSON. The one reply the source sends for "this key never
        has that feed" -- the plain-text ``Feed type access denied.`` (MJHL's public key
        on ``gc``) -- returns ``{}``, which every parser reads as a zero-row frame. Passed
        to ``enrich_pbp`` as the game summary, it leaves the game-meta columns null on
        otherwise enriched rows.

    Raises:
        ValueError: ``league`` is not in the registry (before any request), or the host
            answered HTTP 400 / 422 (the request itself is wrong).
        NoDataError: the host answered HTTP 404.
        AssetFetchError: the fetch failed and the answer is unknown -- a transport
            error, a non-2xx status that outlived the retries (403, 429, 5xx), an
            empty or unparseable body, or an HTTP-200 error sentinel
            (``Undefined Tab <view>`` / ``InvalidView error: <view>``).

    Example:
        The PWHL's season list, raw::

            from sportsdataverse.hockeytech import hockeytech_api
            payload = hockeytech_api("pwhl", "modulekit", "seasons")
            [s["season_name"] for s in payload["SiteKit"]["Seasons"]][:3]

    See Also:
        * :func:`resolve_season_id` -- season end year to ``season_id``
        * ``sportsdataverse.pwhl`` -- the parsed per-league wrappers built on this call
    """
    global _last_request_ts
    url = _build_url(league, feed, view, params)
    referer = _LEAGUE_REFERER.get(league)
    headers: Dict[str, str] = {"User-Agent": _UA, "Accept": "application/json"}
    if referer:
        headers["Referer"] = referer
    where = f"hockeytech_api({league}/{feed}/{view})"  # no URL: it carries the key
    key = resolve_api_key(league, view=view)

    with _RATE_LOCK:
        elapsed = time.monotonic() - _last_request_ts
        if elapsed < _RATE_LIMIT_S:
            time.sleep(_RATE_LIMIT_S - elapsed)
        _last_request_ts = time.monotonic()  # claim the slot before the next thread reads it

    # Error text from requests / download() quotes the URL, which carries the key: redact
    # it, and raise outside the except block so the original is not chained either.
    failure: Optional[Exception] = None
    try:
        resp = download(url, headers=headers, timeout=timeout, num_retries=max_retries)
    except NoDataError as exc:
        failure = NoDataError(_redact(str(exc), key))
    except Exception as exc:  # noqa: BLE001 - any transport failure is a failed fetch
        failure = AssetFetchError(f"{where}: fetch failed: {_redact(f'{type(exc).__name__}: {exc}', key)}")
    finally:
        _last_request_ts = time.monotonic()
    if failure is not None:
        raise failure

    text = resp.text or ""
    # 400/422 -> ValueError, any other non-2xx -> AssetFetchError (the shared rule).
    _check_status(url, getattr(resp, "status_code", 200), _redact(text, key), label=where)
    if _ACCESS_DENIED_RE.match(text):
        return {}
    payload = _parse_body(text, where, key)
    reason = _invalid_view_reason(payload)
    if reason:
        raise AssetFetchError(
            f"{where}: upstream rejected the view ({reason!r}); an error sentinel, not an empty result"
        )
    return payload
