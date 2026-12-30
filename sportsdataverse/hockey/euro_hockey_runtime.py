"""Shared runtime for the European hockey flat-API families (``hockey/<lg>/``).

Every European provider is wrapped politely: at least one second between the END of one
response and the START of the next request to the same host (owner ruling 2026-10-18), and one
request in flight per host. :func:`_polite` is the one throttle, a context manager around one
request, so a family runtime with its own transport (KHL's session, HockeyAllsvenskan's POST
bodies, VHL's pinned resolve) wraps each request in it instead of writing another; it records
the finish on success, on an error response and on an exception alike. :func:`_get` is the plain JSON getter for
families that need nothing else: the shared ``_codegen_runtime._get`` over :data:`SESSION`,
whose every request (each retry ``download()`` makes included) waits its turn, so the error
vocabulary (404 -> ``NoDataError``, 400/422 -> ``ValueError``, anything else ->
``AssetFetchError``) holds unchanged.

:func:`get_text` is the one getter for the families whose answer is a text page (VHL's HTML,
Ligue Magnus' game sheet page, the ELH S3 listing): it fetches, decodes STRICTLY in the declared
charset, and refuses a non-200, a body of the wrong content type, an empty body and (for a
transport that follows redirects itself) a redirect, all under the same error vocabulary.
Shell-page and truncation checks need the page's parser, so each family runs them on the text it
returns.
"""

from __future__ import annotations

import re
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any
from urllib.parse import urlencode, urlsplit

import requests
from requests.adapters import HTTPAdapter

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse.dl_utils import _MAX_RETRY_AFTER, _parse_retry_after, _redact_exception
from sportsdataverse.errors import AssetFetchError, NoDataError

__all__ = ["MIN_INTERVAL", "SESSION", "PoliteSession", "_get", "_polite", "_polite_wait", "get_text"]

#: Minimum seconds from the end of one response to the start of the next request to one host
#: (Phase B ruling: at least 1 s; owner ruling 2026-10-18: measured from the END of the response).
MIN_INTERVAL = 1.0

_last: dict[str, float] = {}  # host -> when its last request finished (or, while one is in flight, started)
_lock = threading.Lock()
_host_locks: dict[str, threading.RLock] = {}


def _polite_wait(url: str, min_interval: float = MIN_INTERVAL) -> None:
    """Sleep until ``min_interval`` seconds have passed since ``url``'s host last answered, then mark the start.

    The mark is provisional: :func:`_polite` overwrites it with the finish time once the response is in.
    Call :func:`_polite` around a request rather than this alone.

    Args:
        url: the URL about to be requested; only its host is used.
        min_interval: the spacing to enforce, in seconds.
    """
    host = urlsplit(url).netloc
    with _lock:
        now = time.monotonic()
        wait = _last.get(host, float("-inf")) + min_interval - now
    if wait > 0:
        time.sleep(wait)
    with _lock:
        _last[host] = time.monotonic()


@contextmanager
def _polite(url: str, min_interval: float = MIN_INTERVAL) -> Iterator[None]:
    """Run one request to ``url`` at least ``min_interval`` s after its host's last response finished.

    One request per host is in flight at a time (other hosts are not held up). However the body
    exits (a response, an error response, an exception), the host's clock is set to the finish time.
    """
    host = urlsplit(url).netloc
    with _lock:
        host_lock = _host_locks.setdefault(host, threading.RLock())
    with host_lock:  # ponytail: requests to one host serialize; that is the rule, not a limitation
        _polite_wait(url, min_interval)
        try:
            yield
        finally:
            with _lock:
                _last[host] = time.monotonic()


class PoliteSession(requests.Session):
    """A ``requests.Session`` whose every request runs inside :func:`_polite`.

    ``dl_utils.download()`` retries inside one call; handing it this session spaces every
    attempt (at least :data:`MIN_INTERVAL` after the previous answer finished), not just the first one.

    See Also:
        * `fastRhockey`_ - SportsDataverse hockey package (R).

    .. _fastRhockey: https://fastRhockey.sportsdataverse.org
    """

    def request(self, method: str | bytes, url: str | bytes, *args: Any, **kwargs: Any) -> requests.Response:
        """Wait for ``url``'s host slot, then send the request as ``requests.Session`` does."""
        with _polite(url if isinstance(url, str) else url.decode()):
            return super().request(method, url, *args, **kwargs)


#: The pooled, throttled session every European hockey JSON request goes through.
SESSION = PoliteSession()
for _scheme in ("https://", "http://"):
    SESSION.mount(_scheme, HTTPAdapter(pool_connections=16, pool_maxsize=32))


def _fetch_json(url: str, params: dict | None = None, **kwargs: Any) -> Any:
    """GET ``url`` as JSON; every attempt starts at least :data:`MIN_INTERVAL` after its host's last answer.

    A 204 / 205 raises ``_rt._NoContent``: a runtime that reads its own envelope calls this and carries
    ``_rt._no_content_is_empty`` on its ``_get``; everything else calls :func:`_get`.

    Args:
        url: fully-built request URL.
        params: query-string parameters; ``None`` values are dropped.
        **kwargs: forwarded to :func:`sportsdataverse._codegen_runtime._get`; ``session``
            defaults to :data:`SESSION`.

    Returns:
        The parsed JSON body.
    """
    kwargs.setdefault("session", SESSION)
    return _rt._get(url, params, transport=_rt._no_content_transport(), **kwargs)


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> Any:
    """GET ``url`` as JSON (:func:`_fetch_json`); a 204 / 205 returns ``{}``, as from the shared chokepoints."""
    return _fetch_json(url, params, **kwargs)


#: Statuses :func:`get_text` retries on a ``transport`` it drives itself, and the attempt budget
#: (first try included). A 429 / 503 may send ``Retry-After`` (seconds or an HTTP-date, capped at
#: ``dl_utils._MAX_RETRY_AFTER``).
RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})
ATTEMPTS = 3


def _retry_after(resp: Any) -> float:
    """Seconds a ``Retry-After`` (seconds or an HTTP-date) asks for, capped; 0 when absent or unreadable."""
    header = (getattr(resp, "headers", None) or {}).get("retry-after")
    return min(_parse_retry_after(str(header)) or 0.0, _MAX_RETRY_AFTER) if header else 0.0


def _decode(url: str, content: bytes | bytearray, content_type: str) -> str:
    """Body bytes -> text, STRICTLY in the declared charset (UTF-8 when none is declared)."""
    m = re.search(r"(?:^|;)\s*charset\s*=\s*[\"']?([\w.:-]+)", content_type or "", re.IGNORECASE)
    charset = m.group(1) if m else "utf-8"
    try:
        text = (content or b"").decode(charset)
    except (LookupError, UnicodeDecodeError) as exc:
        raise AssetFetchError(f"{_rt._where(url)}: body is not valid {charset!r} ({type(exc).__name__})") from None
    if "\ufffd" in text:
        raise AssetFetchError(f"{_rt._where(url)}: replacement characters in the body (charset mismatch)")
    return text


def _send(url: str, call: Callable[[], Any]) -> Any:
    """``call()`` (one request to ``url``), each attempt throttled, retried on a dead connection / 429 / 5xx.

    Returns the last response (a retryable status only once the budget is spent); a connection that
    fails every attempt raises :class:`~sportsdataverse.errors.AssetFetchError`.
    """
    resp: Any = None
    for attempt in range(ATTEMPTS):
        delay = 2.0 * 2**attempt
        try:
            with _polite(url):
                resp = call()
        except OSError as exc:  # curl_cffi's RequestException subclasses OSError
            if attempt == ATTEMPTS - 1:
                _redact_exception(exc)  # curl_cffi's message quotes the URL; download() is not in the way
                raise AssetFetchError(
                    f"{_rt._where(url)}: fetch failed after {ATTEMPTS} attempts: {type(exc).__name__}"
                ) from exc
        else:
            status = getattr(resp, "status_code", None)
            if status not in RETRY_STATUSES or attempt == ATTEMPTS - 1:
                return resp
            if status in (429, 503):  # 429 and 503 may both send Retry-After
                delay = max(delay, _retry_after(resp))
        time.sleep(delay)
    return resp


def get_text(
    url: str,
    params: dict | None = None,
    *,
    transport: Callable[[str], Any] | None = None,
    expect: str | None = None,
    is_missing: Callable[[str], bool] | None = None,
    no_content: bool = False,
    **kwargs: Any,
) -> str:
    """GET a text page (HTML / XML) and return its strictly decoded body, or the error the answer calls for.

    Two ways to fetch, one set of refusals:

    * ``transport=None`` (the default): ``dl_utils.download`` over :data:`SESSION`, which retries and
      waits its turn per attempt itself; ``kwargs`` are forwarded to it.
    * ``transport=fn``: ``fn(full_url)`` returns one response (a ``curl_cffi`` GET with a pinned IP for
      VHL); this function runs every attempt inside :func:`_polite` (a gap after the previous answer) and retries a dead connection,
      a 429 and a 5xx (:data:`ATTEMPTS`, 2 s / 4 s apart, longer when a 429 / 503 sends ``Retry-After``).
      Only a 200 is a page on this path, and a redirect to another URL is refused.

    Args:
        url: the page URL, without the query string.
        params: query parameters; ``None`` values are dropped.
        transport: see above.
        expect: a substring the ``Content-Type`` must contain (``"html"``, ``"xml"``); ``None`` skips
            the check.
        is_missing: with ``transport``, called with the final URL of a redirected answer; ``True`` means
            "this is the site's not-found page" (:class:`~sportsdataverse.errors.NoDataError`), anything
            else redirected is an :class:`~sportsdataverse.errors.AssetFetchError`.
        no_content: a data page whose 204 / 205 is "nothing" (see Raises); the default keeps it a failed fetch.
        **kwargs: forwarded to ``download`` (no ``transport``).

    Returns:
        The decoded body text.

    Raises:
        NoDataError: HTTP 404, or a redirect ``is_missing`` calls the not-found page. With ``no_content=True``
            a 204 / 205 raises its private subclass ``_rt._NoContent``, for a runtime ``_get`` carrying
            ``_rt._no_content_is_empty`` to answer as ``{}``; without it a 204 / 205 is an ``AssetFetchError``.
        ValueError: HTTP 400 / 422.
        AssetFetchError: any other non-200 (after the retries), a dead connection, a body of the wrong
            content type, bytes that do not decode in the declared charset (or decode to replacement
            characters), an empty body, or any other redirect.

    See Also:
        * `fastRhockey`_ - SportsDataverse hockey package (R).

    .. _fastRhockey: https://fastRhockey.sportsdataverse.org
    """
    where = _rt._where(url)
    clean = {k: v for k, v in (params or {}).items() if v is not None}
    full = url + ("?" + urlencode(clean) if clean else "")
    if transport is None:
        with _rt._transport_errors(url):
            resp = _rt.download(url=url, params=clean, **{"session": SESSION, **kwargs})
        _rt._check_response(resp, url)
        if no_content:
            _rt._check_no_content(getattr(resp, "status_code", None))  # the caller's ``_get`` answers {}
    else:
        resp = _send(url, lambda: transport(full))
        status = getattr(resp, "status_code", None)
        if no_content:
            _rt._check_no_content(status)  # the caller's ``_get`` answers {} (EX-SYNC-a)
        if status != 200:
            _rt._check_status(url, status, (getattr(resp, "content", b"") or b"")[:400].decode("utf-8", "replace"))
            raise AssetFetchError(f"{where} answered HTTP {status}, not 200")
    status = getattr(resp, "status_code", 200)
    ctype = (getattr(resp, "headers", None) or {}).get("content-type", "") or ""
    if expect and expect not in ctype.lower():
        raise AssetFetchError(f"{where} answered a non-{expect.upper()} body ({ctype or 'no content type'})")
    content = getattr(resp, "content", None)
    text = (
        _decode(url, content, ctype) if isinstance(content, (bytes, bytearray)) else (getattr(resp, "text", "") or "")
    )
    if not text.strip():
        raise AssetFetchError(f"{where} answered HTTP {status} with an empty body")
    final = getattr(resp, "url", None) or ""
    if transport is not None and final.rstrip("/") != full.rstrip("/"):
        if is_missing is not None and is_missing(final):
            raise NoDataError(f"{where}: no such page (redirected to {_rt._where(final)})")
        raise AssetFetchError(f"{where}: redirected to {_rt._where(final) if final else 'an unknown URL'}")
    return text
