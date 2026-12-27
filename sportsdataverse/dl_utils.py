from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

import json
import logging
import os
import random
import re
import time
from collections.abc import Callable as _Callable, Container as _Container, Iterator as _Iterator, Mapping as _Mapping
from contextlib import suppress as _suppress
from dataclasses import dataclass as _dataclass
from datetime import datetime, timedelta as _timedelta, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import quote, urlsplit, urlunsplit
from itertools import chain, starmap
from typing import (
    Any,
    Literal as _Literal,
    Protocol as _Protocol,
    TypedDict as _TypedDict,
    TypeVar as _TypeVar,
    overload as _overload,
)

import numpy as np
import polars as pl
import requests

from sportsdataverse._deprecation import warn_deprecated
from sportsdataverse._proxy_connect import ProxyHostAdapter
from sportsdataverse.errors import NoDataError, _is_data_body, _may_be_json, _redact_secrets, no_espn_data


if _TYPE_CHECKING:
    from sportsdataverse.cache import CachedResponse as _CachedResponse


logger = logging.getLogger("sdv.dl_utils")
logger.addHandler(logging.NullHandler())


class _RedactSecretsFilter(logging.Filter):
    """Strip credentials from a record's rendered message (it may quote a request URL)."""

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            message = record.getMessage()
        except Exception:  # noqa: BLE001 -- a malformed record is the handler's to report, not ours to raise
            return True
        clean = _redact_secrets(message)
        if clean != message:
            record.msg, record.args = clean, None
        return True


# urllib3 quotes the URL, query string and all, in its DEBUG request line
# (``"GET /v4/sports?apiKey=... HTTP/1.1" 200``), its connection-retry warnings, a
# ``Retry`` adapter's "Incremented Retry for (url=...)", its redirect lines and (2.x,
# on ``urllib3.connection``) "Failed to parse headers (url=...)".
_URLLIB3_LOGGERS = ("urllib3.connectionpool", "urllib3.connection", "urllib3.util.retry", "urllib3.poolmanager")
for _urllib3_logger in _URLLIB3_LOGGERS:
    logging.getLogger(_urllib3_logger).addFilter(_RedactSecretsFilter())

# A request header that carries a credential (``Authorization``, ``Cookie``, ``X-Api-Key``,
# ``x-api-secret``, ``X-Authorization``, ...): dropped from an exception's request, and a
# request that sends one is never cached. ponytail: name-based; a credential under an unrelated
# header name would still be cached -- add the name here.
_SECRET_HEADER = re.compile(r"auth|cookie|key|secret|token|password", re.IGNORECASE)


def _carries_credential(headers: Any, session: Any) -> bool:
    """True when the request authenticates outside its URL: a credential header, or a caller's
    own session holding cookies, ``auth`` or a credential header.

    The cache key is the URL and params only, so such a body would be served to a different
    credential in the same process or cache dir (A-M8), and keying on the credential would store
    it. A key in the URL is part of the key already (and scrubbed from the entry).
    """
    names = [str(h) for h in (headers or {})]
    if session is not None:  # the caller's own; the shared session holds no credential of ours
        if getattr(session, "auth", None) or getattr(session, "cookies", None):
            return True
        names += [str(h) for h in (getattr(session, "headers", None) or {})]
    return any(_SECRET_HEADER.search(n) for n in names)


def _redact_exception(exc: BaseException) -> None:
    """Redact credentials from ``exc`` and every exception chained to it, in place.

    requests' ``ConnectionError`` quotes the request path, query string and all, and
    chains urllib3's ``MaxRetryError``, which quotes it again; re-raising it, or a
    wrapper's ``raise ... from exc``, would print both. Their attributes hold the same
    URL (``err.url``, ``err.request.url``) and the request's ``Authorization`` /
    ``Cookie`` headers, which an error reporter that serializes attributes would send
    on; the URLs are redacted and those headers dropped, as sportsdataverse-js
    ``safeCause`` does.
    """
    seen: set[int] = set()
    todo: list[BaseException | None] = [exc]
    while todo:
        err = todo.pop()
        if err is None or id(err) in seen:
            continue
        seen.add(id(err))
        try:
            text = str(err)
        except Exception:  # noqa: BLE001 -- a broken __str__ must not mask the real failure
            text = ""
        clean = _redact_secrets(text)
        if clean != text:
            err.args = (clean,)
        # String attributes: urllib3's ``url`` and the ``_message`` its ``__reduce__``
        # pickles (a QueueHandler or a worker process would carry it on).
        for name, value in list(getattr(err, "__dict__", {}).items()):
            if isinstance(value, str):
                err.__dict__[name] = _redact_secrets(value)
        request = getattr(err, "request", None)
        url = getattr(request, "url", None)
        if request is not None and isinstance(url, str):
            try:
                request.url = _redact_secrets(url)
            except (AttributeError, TypeError):
                pass
        headers = getattr(request, "headers", None)
        if headers is not None:
            try:
                for name in [h for h in headers if _SECRET_HEADER.search(str(h))]:
                    del headers[name]
            except (AttributeError, TypeError):
                pass
        todo += [err.__cause__, err.__context__]


# Module-level pooled session: reuses TCP connections across the many small
# requests a single workflow makes (e.g. a season crosswalk fires ~50). The
# larger pool sizes support concurrent fetching. urllib3's connection pool is
# thread-safe for concurrent GETs; callers needing isolation pass their own
# ``session=``.
_SHARED_SESSION = requests.Session()
for _scheme in ("https://", "http://"):
    _SHARED_SESSION.mount(_scheme, ProxyHostAdapter(pool_connections=16, pool_maxsize=32))


# Hard ceiling (seconds) on an honored ``Retry-After``. RFC 7231 lets a server
# name an arbitrarily long wait; we cap it so a stray (or hostile) header can't
# park a request in ``time.sleep`` for minutes. 120s comfortably covers real
# rate-limit windows while bounding worst-case latency.
_MAX_RETRY_AFTER = 120.0

# Transient HTTP status codes worth retrying. 429 (rate limit) + 408 (request
# timeout) + the 5xx server-error family are universally transient. 403 is
# included because ESPN's Core v2 API returns it *under load* (not an auth
# failure); it is NOT retried for the hosts in ``_PERMANENT_403_HOSTS``.
_RETRYABLE_STATUS = frozenset({403, 408, 429, 500, 502, 503, 504})

# Hosts whose 403 is a real "forbidden" (a bearer token, a session cookie or a
# subscription the caller lacks, or a site that refuses scripts: FotMob), so a retry
# only burns the backoff (A-L19). Their getters call ``download`` with the default
# ``retry_statuses``.
_PERMANENT_403_HOSTS = frozenset(
    {"api.nfl.com", "premium.pff.com", "comp.uefa.com", "kenpom.com", "herhoopstats.com", "www.fotmob.com"}
)

# Total seconds one ``download`` call may sleep between retries (A-N11).
# ``_MAX_RETRY_AFTER`` bounds ONE honored ``Retry-After``; without a total, four of
# them parked a call for 8 minutes that ``timeout`` does not bound. A retry whose wait
# would cross it is not made: the last response is returned (or the last error raised).
_MAX_TOTAL_RETRY_WAIT = 180.0

# A single wait longer than this is logged at WARNING, so a long sleep is never silent.
_LONG_RETRY_WAIT = 10.0

# Status retries reuse the loop but get their OWN small cap so a genuinely
# permanent 403/forbidden can't spin the full ``num_retries`` (16 requests /
# ~51s) before returning — and so we don't hammer a host already signaling
# "back off." Connection-exception retries still use the full ``num_retries``.
_MAX_STATUS_RETRIES = 4

# ESPN serves the same JSON from two hostnames on different edges: site.api.espn.com (Akamai) and
# site.web.api.espn.com (AWS). Their bot rules deny different networks -- on 2026-12-02 site.api began
# answering 403 "Access Denied" to every DigitalOcean IP while site.web.api answered 200 with identical
# JSON (29 endpoint templates under /apis/site/v2, /apis/v2 and /apis/fantasy/v3 checked, plus
# /apis/common/v3 and /apis/fitt/v3 samples the other way), and Cloudflare Workers see the reverse.
# So a 403 from one host is tried once on the other, every path alike, and when the other answers, the
# host that answered 403 is skipped for ``_ESPN_TWIN_TTL`` seconds so calls stop knocking on a block.
# ``SDV_PY_ESPN_TWIN=0`` (exactly "0") turns the swap off.
_ESPN_TWINS = {"site.api.espn.com": "site.web.api.espn.com", "site.web.api.espn.com": "site.api.espn.com"}
_ESPN_TWIN_TTL = 1800.0
_ENV_ESPN_TWIN = "SDV_PY_ESPN_TWIN"
# host -> time.monotonic() until which it is skipped. Per process; a plain dict is enough under the GIL.
_espn_403_until: dict[str, float] = {}


def _espn_twin_order(url: str) -> tuple[str, str | None]:
    """Return ``(url to try first, url to try on a 403)`` for an ESPN Site API URL.

    The first is the caller's URL unless its host answered 403 within ``_ESPN_TWIN_TTL``; the
    second is the other host's URL, or ``None`` when the URL has no twin or the swap is off.
    """
    parts = urlsplit(str(url))
    host = (parts.hostname or "").lower()
    twin = _ESPN_TWINS.get(host)
    if twin is None or parts.port is not None or os.getenv(_ENV_ESPN_TWIN, "1") == "0":
        return url, None
    twin_url = urlunsplit(parts._replace(netloc=twin))
    if _espn_403_until.get(host, 0.0) > time.monotonic():
        return twin_url, url
    return url, twin_url


def _is_espn_answer(url: str, response: Any) -> bool:
    """True when ``response`` is a 2xx JSON data body: what a twin or proxy leg must return to be used.

    The Site API serves JSON: a binary-typed 2xx is not an answer, and is never decoded; neither is a
    200 carrying ESPN's ``{"code": 503, ...}`` error body.
    """
    if response is None or not 200 <= (getattr(response, "status_code", None) or 0) < 300:
        return False
    if not _may_be_json(response):
        return False
    try:
        return _is_data_body(url, response.json())
    except ValueError:
        return False


def _espn_via_twin(
    send: _Callable[..., requests.Response], fetch_url: str, twin_url: str, logger: logging.Logger, **kwargs: object
) -> requests.Response | None:
    """Accept and remember the other host only if it supplied a usable data response."""
    denied = (urlsplit(fetch_url).hostname or "").lower()
    other = urlsplit(twin_url).hostname or ""
    logger.warning("HTTP 403 from %s; trying %s", denied, other)
    try:
        alt = no_espn_data(send(twin_url, **kwargs))
    except (NoDataError, OSError, ValueError) as e:
        _redact_exception(e)
        logger.warning("%s did not answer: %r", other, e)
        return None
    if alt is None:
        return None
    if _is_espn_answer(twin_url, alt):
        _espn_403_until[denied] = time.monotonic() + _ESPN_TWIN_TTL
        _espn_403_until.pop(other.lower(), None)
        return alt
    logger.warning("%s answered HTTP %s without data; keeping the 403", other, alt.status_code)
    return None


# When BOTH ESPN Site API hosts refuse (or the twin swap is off), the request goes through the owner's
# proxies in order, once each, inside the same attempt: one random IP of the ProxyBonanza package (flat
# rate, datacenter), then Decodo (residential, billed per GB). Opt-in with ``SDV_PY_ESPN_PROXY=1``; the
# credentials are read from the environment at call time -- ``SDV_PY_PROXYBONANZA_KEY`` + ``_PKG`` (or
# ``PROXY_KEY`` + ``PROXY_PKG``; ProxyBonanza),
# ``DECODO_USER_NAME`` + ``DECODO_PASSWORD`` (+ ``DECODO_ENDPOINT``, default ``us.decodo.com:10001``) --
# and a leg without them is skipped. The leg that answers is used first for that host for
# ``_ESPN_TWIN_TTL`` seconds; a 403 through it runs the chain again. Only the twin hosts: Core v2's 403 is
# load shedding (retried), not a network block. A caller's own ``proxy=`` never enters the chain.
# ponytail: a sticky Decodo leg carries every call to that host for 30 min (per-GB cost); add a byte
# budget if ESPN traffic through it ever shows on the Decodo bill.
_ENV_ESPN_PROXY = "SDV_PY_ESPN_PROXY"
_DECODO_ENDPOINT = "us.decodo.com:10001"
_pb_pool: list[str] | None = None  # resolved once per process
_pb_retry_at = 0.0  # after a failed pool lookup, time.monotonic() when it may be tried again
_espn_proxy_until: dict[str, tuple[str, float]] = {}  # host -> (proxy URL, time.monotonic() until)


def _pb_transport(url: str, headers: dict[str, str]) -> tuple[int, str]:
    """The ProxyBonanza package API over ``requests``: its default transport needs curl_cffi, an extra."""
    r = requests.get(url, headers=headers, timeout=30)
    return r.status_code, r.text


def _espn_proxy_legs(logger: logging.Logger) -> list[tuple[str, str]]:
    """``[(leg name, proxy URL), ...]`` in the owner's order; empty when the chain is off."""
    global _pb_pool, _pb_retry_at
    if os.getenv(_ENV_ESPN_PROXY) != "1":
        return []
    legs = []
    # the NCAA pool's names first, then the ones in the maintainers' .Renviron
    key = os.getenv("SDV_PY_PROXYBONANZA_KEY") or os.getenv("PROXY_KEY")
    pkg = os.getenv("SDV_PY_PROXYBONANZA_PKG") or os.getenv("PROXY_PKG")
    if key and pkg and _pb_pool is None and time.monotonic() >= _pb_retry_at:
        from sportsdataverse.mbb.mbb_ncaa_fetch import load_proxybonanza_pool

        try:
            _pb_pool = load_proxybonanza_pool(key, pkg, transport=_pb_transport) or None
        except Exception as e:  # noqa: BLE001 -- a leg's setup failure skips the leg, never the call
            logger.warning("ProxyBonanza pool unavailable (%s); skipping that leg", type(e).__name__)
        if _pb_pool is None:  # a blip or an empty package must not leave only per-GB Decodo for good
            _pb_retry_at = time.monotonic() + _ESPN_TWIN_TTL
    if key and pkg and _pb_pool:
        legs.append(("proxybonanza", random.choice(_pb_pool)))
    user, password = os.getenv("DECODO_USER_NAME"), os.getenv("DECODO_PASSWORD")
    if user and password:
        endpoint = os.getenv("DECODO_ENDPOINT") or _DECODO_ENDPOINT
        legs.append(("decodo", f"http://{quote(user, safe='')}:{quote(password, safe='')}@{endpoint}"))
    return legs


def _espn_sticky_proxy(url: str) -> dict[str, str] | None:
    """The ``proxies=`` of the leg that last answered for ``url``'s host, inside its window."""
    parts = urlsplit(str(url))
    if os.getenv(_ENV_ESPN_PROXY) != "1" or parts.port is not None:  # the chain's own port rule
        return None
    host = (parts.hostname or "").lower()
    proxy, until = _espn_proxy_until.get(host, ("", 0.0))
    return {"http": proxy, "https": proxy} if until > time.monotonic() else None


def _espn_via_proxy(
    send: _Callable[..., requests.Response], url: str, logger: logging.Logger, **kwargs: object
) -> requests.Response | None:
    """The first proxy leg's data answer for an ESPN Site API ``url`` both hosts refused, else ``None``.

    Logs leg names only: a proxy URL carries its credentials.
    """
    parts = urlsplit(str(url))
    host = (parts.hostname or "").lower()
    if host not in _ESPN_TWINS or parts.port is not None:  # the twin's rule: an explicit port is not ESPN's edge
        return None
    _espn_proxy_until.pop(host, None)  # the sticky leg (if any) just failed
    for name, proxy in _espn_proxy_legs(logger):
        try:
            alt = no_espn_data(send(url, proxies={"http": proxy, "https": proxy}, **kwargs))
        except NoDataError:
            raise  # the leg reached ESPN: this URL has no data, and the next leg would only pay to hear it again
        except (OSError, ValueError) as e:
            logger.warning("%s via %s did not answer (%s)", host, name, type(e).__name__)
            continue
        if _is_espn_answer(url, alt):
            logger.warning("HTTP 403 from %s; answered via %s", host, name)
            _espn_proxy_until[host] = (proxy, time.monotonic() + _ESPN_TWIN_TTL)
            return alt
        logger.warning("%s via %s answered HTTP %s without data", host, name, getattr(alt, "status_code", None))
    return None


def _parse_retry_after(value: str) -> float | None:
    """Parse a ``Retry-After`` value into seconds, or ``None`` if unparseable.

    Per RFC 7231 the header is either a non-negative integer count of seconds or
    an HTTP-date. Both forms are clamped at 0 — a numeric ``-5`` or an HTTP-date
    already in the past yields ``0.0`` rather than a negative sleep (which would
    raise ``ValueError`` in ``time.sleep`` and crash the retry loop).
    """
    try:
        return max(0.0, float(value))
    except (TypeError, ValueError):
        pass
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if when is None:
        return None
    if when.tzinfo is None:  # RFC dates are GMT; tolerate a naive parse
        when = when.replace(tzinfo=timezone.utc)
    return max(0.0, (when - datetime.now(timezone.utc)).total_seconds())


def _retry_delay(
    response: object,
    attempt: int,
    *,
    base: float = 0.5,
    cap: float = 4.0,
    max_retry_after: float = _MAX_RETRY_AFTER,
    jitter: bool = True,
) -> float:
    """Seconds to wait before the next retry.

    Honors a ``Retry-After`` header (429 / 503 rate limiting) when present so we
    back off exactly as the server asks -- both the numeric-seconds and
    HTTP-date forms RFC 7231 permits -- bounded by ``max_retry_after`` so an
    outsized value can't park the request in ``time.sleep`` indefinitely. When
    the header is absent or unparseable, falls back to capped exponential
    backoff (gentler than a fixed sleep on quick-recovery transients, politer
    than hammering on persistent ones). ``jitter`` (default on) spreads the
    exponential fallback over 50-100% of the computed delay so concurrent
    workers don't re-hit a recovering host in lockstep (a thundering herd); the
    server-dictated ``Retry-After`` path is left exact.
    """
    headers = getattr(response, "headers", None)
    retry_after = headers.get("Retry-After") if headers else None
    if retry_after:
        secs = _parse_retry_after(retry_after)
        if secs is not None:
            return min(max_retry_after, secs)
    delay: float = min(cap, base * (2**attempt))
    if jitter:
        delay *= 0.5 + random.random() * 0.5
    return delay


def _retryable_status(status: int | None, retry_statuses: _Container[int], permanent_403: bool) -> bool:
    """A permanent refusal rules out only a 403, even on a host that also throttles."""
    return status in retry_statuses and not (status == 403 and permanent_403)


def _log_retryable_response(
    response: requests.Response,
    status: int | None,
    url: str,
    logger: logging.Logger,
    retries: int,
    budget: int,
    delay: float | None,
) -> None:
    """Report a terminal status separately from an immediate (zero-delay) retry."""
    target = _redact_secrets(str(getattr(response, "url", url)))
    if delay is None:
        logger.warning(
            "retryable status %s persisted after %d retr%s; returning to caller for url (%s)",
            status,
            retries,
            "y" if retries == 1 else "ies",
            target,
        )
    else:
        logger.warning(
            "retryable status %s - %s for url (%s) [status retry %d/%d]",
            status,
            getattr(response, "reason", "?"),
            target,
            retries + 1,
            budget,
        )


def _retry_wait(response: object, attempt: int, *, remaining: int, waited: float, max_wait: float) -> float | None:
    """Apply the shared time budget to a status or transport retry. Zero means retry immediately."""
    delay = _retry_delay(response, attempt)
    if remaining > 0 and waited + delay <= max_wait:
        return delay
    return None


def _wait(delay: float, url: str, logger: logging.Logger) -> float:
    """Sleep ``delay`` seconds before a retry (at WARNING when it is long); returns ``delay``."""
    if delay > _LONG_RETRY_WAIT:
        logger.warning("waiting %.0fs before retrying url (%s)", delay, _redact_secrets(str(url)))
    time.sleep(delay)
    return delay


#: Default retry budget and per-request timeout, overridable by environment so a
#: caller that cannot pass kwargs -- CI, a batch job, a notebook -- can bound how
#: long a hostile endpoint parks the process. The defaults are unchanged: 15
#: retries at a 30s timeout is right for a scraper that must not lose a game, but
#: it is badly wrong for a test suite, where one unreachable host can burn
#: 15 x 30s plus backoff on a single call. CI sets these low.
_ENV_TIMEOUT = "SDV_PY_HTTP_TIMEOUT"
_ENV_RETRIES = "SDV_PY_HTTP_RETRIES"
#: Overrides :data:`_MAX_TOTAL_RETRY_WAIT` in whole seconds (a fraction or a value under 1 is
#: ignored, like the other two): a caller serving requests, whose worker must not sleep
#: minutes on a throttled host, sets it low.
_ENV_MAX_WAIT = "SDV_PY_HTTP_MAX_WAIT"
_DEFAULT_TIMEOUT = 30
_DEFAULT_RETRIES = 15


class _Unset:
    """Sentinel for "argument omitted", distinct from an explicit ``None``.

    ``timeout=None`` is meaningful to ``requests``: it means *no* timeout, wait
    forever. Defaulting the parameter to ``None`` would have quietly reinterpreted
    that as "use 30s", changing behavior for any caller who passed it deliberately.
    No caller in this repo does -- both variable call sites are typed ``int`` -- but
    ``download`` is public API, so the two cases stay distinguishable.
    """

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return "<unset>"


_UNSET = _Unset()


def _env_int(name: str, default: int) -> int:
    """Read a positive int from the environment, falling back on anything unusable.

    A malformed or non-positive value is IGNORED rather than raising: this runs on
    every request, and a typo in an env var must not take the whole process down.

    Args:
        name: Environment variable to read.
        default: Value to use when unset, unparseable, or not positive.

    Returns:
        The parsed override, or ``default``.
    """
    raw = os.environ.get(name)
    if raw is None:
        return default
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return default
    return value if value > 0 else default


def _cache_decision(
    url: str,
    params: _Mapping[str, object],
    ttl: _timedelta | float | None,
    *,
    enabled: bool,
    credentialed: bool,
    has_body: bool,
) -> tuple[bool, dict[str, object]]:
    """Return eligibility and the same normalized parameters for reads and writes."""
    from sportsdataverse.cache import _resolve_ttl

    # Requests omits None-valued parameters. Neither credentials nor a body
    # are part of the cache key, so their responses must never be shared.
    cache_params = {k: v for k, v in params.items() if v is not None}
    cacheable = (
        enabled
        and not credentialed
        and not has_body
        and _resolve_ttl(url, ttl, params=cache_params).total_seconds() > 0
    )
    return cacheable, cache_params


def _cache_payload(response: requests.Response, url: str) -> object | None:
    """Decode one candidate without caching error envelopes or rejected scalars.

    None is never a valid data body. Empty lists, mappings and accepted text are
    valid and must survive the distinction between a miss and an empty result.
    """
    try:
        body: object = response.json()
        if _is_data_body(url, body):
            return body
    except (ValueError, OSError):
        # Return the response unchanged even if its body cannot be decoded.
        pass
    return None


def _cache_json(
    response: requests.Response, url: str, params: dict[str, object], ttl: _timedelta | float | None
) -> None:
    """Cache a data body without turning an unavailable cache into a failed download."""
    from sportsdataverse.cache import cache_set

    payload = _cache_payload(response, url)
    if payload is not None:
        with _suppress(ValueError, OSError):
            cache_set(url, params, payload, ttl=ttl)


class _Session(_Protocol):
    """Request methods used by the gateway, including caller-supplied sessions."""

    @property
    def get(self) -> _Callable[..., requests.Response]: ...

    @property
    def post(self) -> _Callable[..., requests.Response]: ...


class _DownloadOptions(_TypedDict, total=False):
    """Forwarded options for wrappers that supply their own headers and query parameters."""

    proxy: _Mapping[str, str] | None
    timeout: float | tuple[float, float] | None
    num_retries: int | None
    session: _Session | None
    logger: logging.Logger | None
    cache_ttl: _timedelta | float | None
    retry_statuses: _Container[int]
    data: object
    json_body: object


class _DownloadOptionsWithHeaders(_DownloadOptions, total=False):
    headers: _Mapping[str, str] | None


class _DownloadOptionsWithParams(_DownloadOptionsWithHeaders, total=False):
    params: _Mapping[str, object] | None


def _read_download_response(response: requests.Response) -> tuple[requests.Response, int | None]:
    """Surface ESPN missing-data envelopes before classifying a status for retry or caching."""
    checked = no_espn_data(response)
    return checked, getattr(checked, "status_code", None)


def _log_transport_retry(
    response: requests.Response | None, e: OSError, url: str, logger: logging.Logger, attempt: int, num_retries: int
) -> None:
    """Include response details only when the current request got far enough to bind a response."""
    if response is not None:
        logger.warning(
            "%s: %s - %s for url (%s) [retry %d/%d]",
            e,
            getattr(response, "status_code", "?"),
            getattr(response, "reason", "?"),
            _redact_secrets(str(getattr(response, "url", url))),
            attempt + 1,
            num_retries,
        )
    else:
        logger.warning(
            "%s for url (%s) [retry %d/%d]",
            e,
            _redact_secrets(url),
            attempt + 1,
            num_retries,
        )


def _request_limits(
    timeout: float | tuple[float, float] | None | _Unset, num_retries: int | None | _Unset
) -> tuple[float | tuple[float, float] | None | _Unset, int]:
    """Resolve the environment at call time. None disables timeout but defaults retries."""
    if timeout is _UNSET:
        timeout = _env_int(_ENV_TIMEOUT, _DEFAULT_TIMEOUT)
    if isinstance(num_retries, _Unset) or num_retries is None:
        num_retries = _env_int(_ENV_RETRIES, _DEFAULT_RETRIES)
    return timeout, num_retries


class _DownloadRoute:
    """Per-call ESPN fallback state. A caller's own proxy never enters the automatic chain."""

    def __init__(self, url: str, proxy: _Mapping[str, str] | None) -> None:
        self.url = url
        self.fetch_url, self.twin_url = _espn_twin_order(url)
        self.proxy_url = url if proxy is None else None
        self.sticky = None if proxy is not None else _espn_sticky_proxy(url)
        self.proxy = proxy if proxy is not None else self.sticky

    def _forget_proxy(self) -> None:
        _espn_proxy_until.pop((urlsplit(str(self.url)).hostname or "").lower(), None)
        self.proxy = None

    def drop_unanswered(self, response: requests.Response, status: int | None) -> bool:
        """A remembered leg returning a non-data page can give way to a direct attempt."""
        if (
            self.sticky is not None
            and self.proxy is self.sticky
            and status != 403
            and not _is_espn_answer(self.fetch_url, response)
        ):
            self._forget_proxy()
            return True
        return False

    def resolve_refusal(
        self,
        send: _Callable[..., requests.Response],
        response: requests.Response,
        logger: logging.Logger,
        **kwargs: object,
    ) -> tuple[requests.Response, int]:
        """Try each available alternative once and preserve the original 403 if none answer."""
        if self.twin_url is not None:
            alt = _espn_via_twin(send, self.fetch_url, self.twin_url, logger, proxies=self.proxy, **kwargs)
            self.twin_url = None
            if alt is not None:
                return alt, alt.status_code
        if self.proxy_url is not None:
            alt = _espn_via_proxy(send, self.proxy_url, logger, **kwargs)
            self.proxy_url = None
            if alt is not None:
                return alt, alt.status_code
            self.proxy = None  # a sticky leg that answered 403 must not carry this call's retries
        return response, 403

    def on_transport_error(self) -> None:
        """Forget failed remembered routes so retries start with the caller's host."""
        if self.fetch_url != self.url:
            _espn_403_until.pop((urlsplit(str(self.url)).hostname or "").lower(), None)
            self.fetch_url, self.twin_url = self.url, None
        if self.sticky is not None and self.proxy is self.sticky:
            self._forget_proxy()


@_dataclass
class _RetryBudget:
    """All failures spend attempts and wait time. Only status retries spend the extra cap."""

    url: str
    logger: logging.Logger
    attempts: int
    max_wait: float
    waited: float = 0.0
    status_retries: int = 0

    def delay(self, response: requests.Response | None, attempt: int, *, status: bool = False) -> float | None:
        remaining = self.attempts - attempt - 1
        if status:
            remaining = min(remaining, _MAX_STATUS_RETRIES - self.status_retries)
        return _retry_wait(response, attempt, remaining=remaining, waited=self.waited, max_wait=self.max_wait)

    def retry_status(self, response: requests.Response, status: int | None, attempt: int) -> bool:
        delay = self.delay(response, attempt, status=True)
        limit = min(self.attempts - 1, _MAX_STATUS_RETRIES)
        _log_retryable_response(response, status, self.url, self.logger, self.status_retries, limit, delay)
        if delay is None:
            return False
        self.status_retries += 1
        self.waited += _wait(delay, self.url, self.logger)
        return True

    def retry_transport(
        self, response: requests.Response | None, error: OSError, attempt: int, params: _Mapping[str, object]
    ) -> bool:
        if getattr(error, "code", None) == 404:
            self.logger.error(_redact_secrets(f"404: {self.url} \nparams: {params}"))
        delay = self.delay(response, attempt)
        if delay is None:
            self.logger.error(_redact_secrets(f"Retry Limit Exceeded: {self.url} \nparams: {params}\n {error}"))
            return False
        _log_transport_retry(response, error, self.url, self.logger, attempt, self.attempts - 1)
        self.waited += _wait(delay, self.url, self.logger)
        return True


def _store_download(
    response: requests.Response,
    status: int | None,
    url: str,
    cacheable: bool,
    cache_params: dict[str, object],
    cache_ttl: _timedelta | float | None,
) -> None:
    """Decode only cacheable 2xx JSON candidates. Table readers consume the original bytes."""
    if cacheable and status is not None and 200 <= status < 300 and _may_be_json(response):
        _cache_json(response, url, cache_params, cache_ttl)


# A caller explicitly disabling the cache can use the full requests API.
@_overload
def download(
    url: str,
    params: _Mapping[str, object] | None = None,
    headers: _Mapping[str, str] | None = None,
    proxy: _Mapping[str, str] | None = None,
    timeout: float | tuple[float, float] | None | _Unset = _UNSET,
    num_retries: int | None | _Unset = _UNSET,
    session: _Session | None = None,
    logger: logging.Logger | None = None,
    *,
    cache_ttl: _Literal[0],
    retry_statuses: _Container[int] = _RETRYABLE_STATUS,
    data: object = None,
    json_body: object = None,
) -> requests.Response: ...


@_overload
def download(
    url: str,
    params: _Mapping[str, object] | None = None,
    headers: _Mapping[str, str] | None = None,
    proxy: _Mapping[str, str] | None = None,
    timeout: float | tuple[float, float] | None | _Unset = _UNSET,
    num_retries: int | None | _Unset = _UNSET,
    session: _Session | None = None,
    logger: logging.Logger | None = None,
    cache_ttl: _timedelta | float | None = None,
    retry_statuses: _Container[int] = _RETRYABLE_STATUS,
    data: object = None,
    json_body: object = None,
) -> requests.Response | _CachedResponse: ...


def download(
    url: str,
    params: _Mapping[str, object] | None = None,
    headers: _Mapping[str, str] | None = None,
    proxy: _Mapping[str, str] | None = None,
    timeout: float | tuple[float, float] | None | _Unset = _UNSET,
    num_retries: int | None | _Unset = _UNSET,
    session: _Session | None = None,
    logger: logging.Logger | None = None,
    cache_ttl: _timedelta | float | None = None,
    retry_statuses: _Container[int] = _RETRYABLE_STATUS,
    data: object = None,
    json_body: object = None,
) -> requests.Response | _CachedResponse:
    """Download a URL with retries and ESPN-aware error handling.

    Canonical HTTP gateway used by every wrapper in the package. Wraps
    :mod:`requests` with an exponential-style retry loop, raises
    :class:`~sportsdataverse.errors.NoDataError` on any 404 -- an ESPN
    200-with-``code:404`` body included, and release assets on GitHub too.
    Retryable statuses (403/408/429/5xx) and connection failures are retried
    and logged through ``logger``; once the status budget is spent the last
    response is RETURNED, not raised, so read its body through
    ``_codegen_runtime._download_json``. A connection failure that outlives
    the budget is re-raised (see Raises).

    A 403 from ``site.api.espn.com`` is tried once, with no wait, on
    ``site.web.api.espn.com`` (and the reverse), which serves the same JSON
    from a different edge. Only a 2xx from the twin that carries data (not an
    error body or an HTML page) is used, and then the
    host that answered 403 is skipped for 30 minutes; any other answer leaves
    the call as it was. The swap can add one ``timeout`` to the first attempt.
    ``SDV_PY_ESPN_TWIN=0`` (exactly ``"0"``) turns this off.

    With ``SDV_PY_ESPN_PROXY=1`` (and no ``proxy=``), a 403 that neither host
    answers with data is then tried once per call through ProxyBonanza and then
    Decodo, credentials from the environment; the leg that answers carries that
    host's calls for 30 minutes. This can add a pool lookup and two ``timeout``
    to the call, and a 404 through a leg raises like any other 404.

    Args:
        url: Target URL.
        params: Query-string parameters as a ``dict``. Forwarded to
            ``requests.Session.get``.
        headers: Extra HTTP headers as a ``dict``.
        proxy: Proxy configuration in the ``requests`` ``proxies=`` shape
            (e.g. ``{"http": "http://host:port", "https": "http://host:port"}``).
        timeout: Per-request timeout in seconds. When omitted, reads
            ``SDV_PY_HTTP_TIMEOUT`` and falls back to ``30``. Pass ``None``
            explicitly for NO timeout (``requests`` waits indefinitely) -- that is
            forwarded unchanged and does NOT consult the environment.
        num_retries: Maximum retries before giving up. When omitted or ``None``,
            reads ``SDV_PY_HTTP_RETRIES`` and falls back to ``15``. Unlike
            ``timeout``, ``None`` is treated as "omitted" -- there is no
            "infinite retries" reading for it to mean.
        session: Optional ``requests.Session`` to reuse. Defaults to the
            module-level pooled ``_SHARED_SESSION`` when ``None`` — its
            connection pool *and cookie jar* are shared across all calls that
            don't pass their own session. Pass an explicit ``requests.Session``
            when you need isolation (separate cookies / auth / proxy lifecycle).
        logger: Optional ``logging.Logger``. Defaults to the package
            logger ``"sdv.dl_utils"``.
        cache_ttl: Response-cache lifetime (``timedelta`` or seconds; ``0`` never
            caches); ``None`` uses the URL's tier. A request that authenticates
            outside its URL -- a credential header (``Authorization``, ``Cookie``,
            ``X-Api-Key``, ...) or a ``session`` holding cookies or ``auth`` -- is never
            cached, whatever this says: the cache key holds no credential, so the body
            would be served to another one.
        retry_statuses: Iterable of HTTP status codes to retry (with the same
            ``Retry-After``-aware backoff as connection failures). Defaults to
            :data:`_RETRYABLE_STATUS` (403/408/429/500/502/503/504). Pass a
            narrower set (e.g. ``{429, 503}``) for an auth'd endpoint where a
            403 is a real forbidden rather than ESPN-under-load. A 403 from a host
            in :data:`_PERMANENT_403_HOSTS` is never retried. The ESPN Site API twin
            swap is not a retry (another host, no wait) and does not read this set.
        data: Form body. When ``data`` or ``json_body`` is given the request is
            a ``POST`` and is never cached. A POST is retried exactly like a GET
            (same budget, statuses and backoff), which assumes the endpoint is an
            idempotent READ API that takes its query as a body; do not send a
            write through this gateway.
        json_body: JSON body (see ``data``); sent as ``requests``' ``json=``.
            Named ``json_body`` so it never shadows the :mod:`json` module here.

    Raises:
        NoDataError: When the host answers 404, or ESPN answers 200 with a
            ``{"code": 404, ...}`` body. Not retried -- it is a definitive
            "no data", and retrying only adds load against a rate-limited host.
        requests.exceptions.RequestException: When the retry budget is exhausted
            on a connection-level failure; the most recent exception is re-raised.
            A malformed request (``MissingSchema``, ``InvalidURL``, ``InvalidHeader``,
            all ``ValueError`` subclasses) is raised at once, without a retry.

    Note:
        Precedence for ``timeout`` / ``num_retries`` is **explicit argument >
        environment > default**. The environment is read at CALL time, not import
        time, so a test or CI step can set it after the module is imported. A
        malformed or non-positive env value is ignored in favor of the default
        rather than raising -- this runs on every request, so a typo must not take
        the process down.

        Transport failures (``OSError``, including requests connection errors)
        use the retry budget. An unexpected adapter failure such as an
        ``AttributeError`` propagates immediately, including on a fallback
        host. The adapter never gets another attempt for that error.

        The waits between retries share one budget of
        :data:`_MAX_TOTAL_RETRY_WAIT` seconds per call (``SDV_PY_HTTP_MAX_WAIT``,
        whole seconds, overrides it; a single ``Retry-After`` is capped at :data:`_MAX_RETRY_AFTER`);
        a retry whose wait would cross it is not made, and a wait over
        :data:`_LONG_RETRY_WAIT` seconds is logged at WARNING.

    Returns:
        The final ``requests.Response``. When the retry budget is exhausted on
        a retryable status the last response is returned unchanged (callers key
        on ``.status_code``); a connection-level failure re-raises instead.

    Example:
        Quick start::

            from sportsdataverse._codegen_runtime import _download_json
            from sportsdataverse.dl_utils import download

            url = "https://site.api.espn.com/apis/site/v2/sports/basketball/wnba/teams"
            resp = download(url)  # the Response; check resp.status_code before using it
            data = _download_json(download, url)  # JSON under the error vocabulary

        Custom retries and timeout::

            resp = download(url, num_retries=5, timeout=30)

        Add headers::

            resp = download(
                "https://site.api.espn.com/apis/site/v2/sports/basketball/wnba/teams",
                headers={"User-Agent": "sportsdataverse-py"},
            )

        Pass query-string parameters with ``params=``::

            resp = download(
                "https://site.api.espn.com/apis/site/v2/sports/football/college-football/scoreboard",
                params={"groups": "80", "dates": "20240907"},
            )

        See Also:
            * `requests`_ -- underlying HTTP library.
            * `httpx`_ -- modern async alternative if a future refactor
              wants concurrent fetching.

        .. _requests: https://requests.readthedocs.io
        .. _httpx: https://www.python-httpx.org
    """
    timeout, num_retries = _request_limits(timeout, num_retries)
    # An authenticated request is never cached (A-M8): checked before the shared session
    # stands in for a missing one.
    credentialed = _carries_credential(headers, session)
    session, params, logger = init_request_settings(params, session, logger)

    from sportsdataverse.cache import CachedResponse, cache_get, get_cache_mode

    body = {k: v for k, v in (("data", data), ("json", json_body)) if v is not None}
    cacheable, cache_params = _cache_decision(
        url, params, cache_ttl, enabled=get_cache_mode() != "off", credentialed=credentialed, has_body=bool(body)
    )
    cached = cache_get(url, cache_params, ttl=cache_ttl) if cacheable else None
    if cached is not None:
        return CachedResponse(cached, url=url, status_code=200, from_cache=True)

    route = _DownloadRoute(url, proxy)
    attempts = max(int(num_retries), 0) + 1
    budget = _RetryBudget(url, logger, attempts, _env_int(_ENV_MAX_WAIT, int(_MAX_TOTAL_RETRY_WAIT)))
    permanent_403 = urlsplit(str(url)).hostname in _PERMANENT_403_HOSTS
    for attempt in range(attempts):
        # A connection error must not reuse the previous attempt's response: its Retry-After would
        # be honored again and spend the wait budget on a stale answer.
        response = None
        try:
            send = session.post if body else session.get
            response = send(
                route.fetch_url, params=params, proxies=route.proxy, headers=headers, timeout=timeout, **body
            )
            response, status = _read_download_response(response)
            if route.drop_unanswered(response, status) and attempt < attempts - 1:
                continue
            if status == 403:
                response, status = route.resolve_refusal(
                    send, response, logger, params=params, headers=headers, timeout=timeout, **body
                )
            if _retryable_status(status, retry_statuses, permanent_403) and budget.retry_status(
                response, status, attempt
            ):
                continue
            _store_download(response, status, url, cacheable, cache_params, cache_ttl)
            return response
        except NoDataError:
            # A 404 (or ESPN's 200-with-`code:404` body) is a definitive "no data"
            # answer — retrying cannot change it and only amplifies load against a
            # rate-limited host. Fail fast instead of burning the retry budget.
            raise
        except ValueError as e:
            # A malformed request (requests' MissingSchema / InvalidURL / InvalidSchema /
            # InvalidHeader are all ValueErrors) fails the same way every time: raise it
            # now instead of retrying it with backoff for ~50 s (A-L30).
            _redact_exception(e)
            raise
        except (requests.exceptions.InvalidJSONError, TypeError) as e:
            # An unencodable ``json_body`` is a bad request that fails the same way on every retry:
            # ``float("nan")`` is requests' InvalidJSONError (an OSError), a ``date`` / ``Decimal``
            # json's TypeError. Any other TypeError is a programming error: raised now, not retried.
            _redact_exception(e)
            if isinstance(e, TypeError) and json_body is None:
                raise
            raise ValueError(f"the request body is not valid JSON: {e}") from e
        except Exception as e:
            # Before anything logs or re-raises it: requests quotes the URL, key and all.
            _redact_exception(e)
            # requests.RequestException inherits OSError. Do not replay implementation
            # defects, especially after a write may already have reached the provider.
            if not isinstance(e, OSError):
                raise
            route.on_transport_error()
            if not budget.retry_transport(response, e, attempt, params):
                raise

    raise RuntimeError("Request ended without a response or exception")  # pragma: no cover


def init_request_settings(
    params: _Mapping[str, object] | None, session: _Session | None, logger: logging.Logger | None
) -> tuple[_Session, _Mapping[str, object], logging.Logger]:
    """Fill in the defaults :func:`download` uses for anything the caller left as ``None``.

    Args:
        params: Query parameters; ``None`` becomes ``{}``.
        session: A ``requests.Session``; ``None`` becomes the package's shared pooled session.
        logger: A ``logging.Logger``; ``None`` becomes the ``sdv.dl_utils`` module logger.

    Returns:
        tuple: ``(session, params, logger)`` with every ``None`` replaced.

    Example:
        The defaults ``download()`` would use::

            from sportsdataverse.dl_utils import init_request_settings
            session, params, logger = init_request_settings(None, None, None)

    See Also:
        * :func:`download` -- the only caller
    """
    if params is None:
        params = {}

    if session is None:
        session = _SHARED_SESSION

    if logger is None:
        logger = logging.getLogger("sdv.dl_utils")  # its NullHandler is added once, at import
    return session, params, logger


def flatten_json_iterative(dictionary: dict[str, Any], sep: str = ".", ind_start: int = 0) -> dict[str, Any]:
    """Flatten a nested JSON dict into a single-level dict.

    Args:
        dictionary: Nested dict to flatten.
        sep: Separator used to join nested keys. Defaults to ``"."``.
        ind_start: Starting index for list elements. Defaults to ``0``.

    Returns:
        A flat ``dict`` with composite string keys.

    Example:
        Flatten a nested ESPN-shaped payload::

            from sportsdataverse.dl_utils import flatten_json_iterative

            payload = {
                "game": {
                    "id": "401628334",
                    "competitors": [{"team": "Ohio State"}, {"team": "Marshall"}],
                }
            }
            flat = flatten_json_iterative(payload)
            # {'game.id': '401628334',
            #  'game.competitors.0.team': 'Ohio State',
            #  'game.competitors.1.team': 'Marshall'}

        See Also:
            * :func:`key_check` -- a safe single-key read from the same kind of payload
    """

    def unpack_one(parent_key: str, parent_value: object) -> _Iterator[tuple[str, object]]:
        """Unpack one level (only one) of nesting in json file"""

        # Unpacking one level

        if isinstance(parent_value, dict):
            for key, value in parent_value.items():
                t1 = parent_key + sep + key

                yield t1, value

        elif isinstance(parent_value, list):
            i = ind_start

            for value in parent_value:
                t2 = parent_key + sep + str(i)

                i += 1

                yield t2, value
        else:
            yield parent_key, parent_value

    # Continue iterating the unpack_one function until the terminating condition is satisfied

    while True:
        # Continue unpacking the json file until all values are atomic elements (aka neither a dictionary nor a list)

        dictionary = dict(chain.from_iterable(starmap(unpack_one, dictionary.items())))

        # Terminating condition: none of the values in the json file are a dictionary or a list

        if not any(isinstance(value, dict) for value in dictionary.values()) and not any(
            isinstance(value, list) for value in dictionary.values()
        ):
            break

    return dictionary


def normalize_team_roster_columns(teams_df: pl.DataFrame) -> pl.DataFrame:
    """Normalize the raw ESPN team-detail frame used by the ``*_game_rosters`` helpers.

    Every league's ``helper_<lg>_team_items`` fetches a per-team payload from the
    ESPN core API, pops the heavyweight nested keys, then flattens what remains with
    :func:`pandas.json_normalize`. Historically the resulting frame was renamed by
    *position* (``teams_df.columns = [16 hard-coded names]``), which broke the moment
    ESPN added or dropped a top-level field for a given league/game (e.g.
    ``awards_$ref`` / ``coaches_$ref`` appearing for some college payloads -> a
    width-18 frame fed a width-16 name list -> ``ShapeError``).

    This helper renames by *source key* instead, so column drift is survivable:

    * extra columns ESPN adds (any leftover ``*_$ref`` / ``*_href`` reference link,
      or unknown fields) are dropped,
    * known fields are renamed to the canonical ``team_*`` schema regardless of
      their position, and
    * ``logos`` is preserved untouched for the caller's logo-flattening step.

    Args:
        teams_df: Flattened per-team frame whose columns are the raw ESPN keys
            (camelCase, possibly containing ``$ref``), e.g. ``id``, ``guid``,
            ``displayName``, ``alternateIds_sdr``, ``logos``, ``awards_$ref``.

    Returns:
        A polars DataFrame with the canonical team columns (those present in the
        input), plus ``logos`` when supplied. Column order follows the canonical
        schema, with ``logos`` last.

    Example:
        Used internally by every ``helper_<lg>_team_items``::

            from sportsdataverse.dl_utils import normalize_team_roster_columns
            teams_df = normalize_team_roster_columns(teams_df)

        See Also:
            * :func:`sportsdataverse.nfl.espn_nfl_game_rosters` -- one of the ``*_game_rosters`` callers
    """
    # Canonicalize raw keys: $ref -> href, camelCase -> snake_case. Matches the
    # convention the sibling roster/athlete helpers already use.
    teams_df = teams_df.rename({c: underscore(c.replace("$ref", "href")) for c in teams_df.columns})

    # Source (post-underscore) -> canonical target name.
    rename_map = {
        "id": "team_id",
        "guid": "team_guid",
        "uid": "team_uid",
        "slug": "team_slug",
        "location": "team_location",
        "name": "team_name",
        "nickname": "team_nickname",
        "abbreviation": "team_abbreviation",
        "display_name": "team_display_name",
        "short_display_name": "team_short_display_name",
        "color": "team_color",
        "alternate_color": "team_alternate_color",
        "is_active": "is_active",
        "is_all_star": "is_all_star",
        "alternate_ids_sdr": "team_alternate_ids_sdr",
    }
    present = {src: dst for src, dst in rename_map.items() if src in teams_df.columns}
    teams_df = teams_df.rename(present)

    # Keep only the canonical columns we know about (+ logos for downstream
    # flattening). Anything else ESPN added (e.g. awards_href, coaches_href) is
    # dropped instead of crashing a positional rename.
    keep = [dst for dst in rename_map.values() if dst in teams_df.columns]
    if "logos" in teams_df.columns:
        keep.append("logos")
    return teams_df.select(keep)


_V = _TypeVar("_V")
_Fallback = _TypeVar("_Fallback")
_EMPTY_ARRAY = np.array([])


def key_check(
    obj: _Mapping[str, _V], key: str, replacement: _Fallback | np.ndarray = _EMPTY_ARRAY
) -> _V | _Fallback | np.ndarray:
    """Return ``obj[key]`` when present, otherwise ``replacement``.

    Convenience helper used throughout the parsers when an upstream JSON
    payload sometimes omits a field. Defaults the fallback to an empty
    NumPy array so the result slots into vectorized downstream code
    without a branch.

    Args:
        obj: Mapping-like object to look up in.
        key: Key to fetch.
        replacement: Value to return when ``key`` is missing.

    Returns:
        Any: ``obj[key]`` when ``key`` is present, otherwise ``replacement`` (an empty
            ``numpy.ndarray`` by default).

    Example:
        Default empty-array fallback::

            from sportsdataverse.dl_utils import key_check

            payload = {"score": 21}
            key_check(payload, "score")
            # 21
            key_check(payload, "missing")
            # array([], dtype=float64)

        Custom fallback::

            key_check(payload, "missing", replacement=None)
            # None

        See Also:
            * :func:`flatten_json_iterative` -- flatten a whole payload instead
    """
    if key in obj.keys():
        return obj[key]
    return np.array([]) if replacement is _EMPTY_ARRAY else replacement


@pl.api.register_dataframe_namespace("janitor")
class ColumnJanitor:
    """The ``DataFrame.janitor`` namespace: column-name clean-up on any polars frame.

    Importing ``sportsdataverse`` registers it. ``clean_names()`` snake-cases every column with
    :func:`underscore`; ``to_pascal_case`` / ``to_camel_case`` / ``to_kebab_case`` are deprecated
    (0.2.0; removed in 0.4.0) in favor of ``df.rename`` with :func:`camelize` / :func:`kebabize`.

    Example:
        Snake-case a frame's columns::

            import polars as pl
            import sportsdataverse  # noqa: F401  (registers the namespace)
            pl.DataFrame({"homeTeamScore": [1]}).janitor.clean_names().columns  # ["home_team_score"]

        See Also:
            * :func:`underscore` / :func:`kebabize` / :func:`camelize` -- the three case converters
    """

    def __init__(self, df: pl.DataFrame) -> None:
        self._df = df

    def clean_names(self) -> pl.DataFrame:
        return self._df.rename({c: underscore(c) for c in self._df.columns})

    # C-L59: no caller anywhere; deprecated, not deleted (public on every DataFrame's ``janitor``).
    def to_pascal_case(self) -> pl.DataFrame:
        warn_deprecated(
            "DataFrame.janitor.to_pascal_case",
            replacement="df.rename(sportsdataverse.dl_utils.camelize)",
            since="0.2.0",
            removed_in="0.4.0",
        )
        return self._df.rename({c: camelize(c, True) for c in self._df.columns})

    def to_camel_case(self) -> pl.DataFrame:
        warn_deprecated(
            "DataFrame.janitor.to_camel_case",
            replacement="df.rename(lambda c: sportsdataverse.dl_utils.camelize(c, False))",
            since="0.2.0",
            removed_in="0.4.0",
        )
        return self._df.rename({c: camelize(c, False) for c in self._df.columns})

    def to_kebab_case(self) -> pl.DataFrame:
        warn_deprecated(
            "DataFrame.janitor.to_kebab_case",
            replacement="df.rename(sportsdataverse.dl_utils.kebabize)",
            since="0.2.0",
            removed_in="0.4.0",
        )
        return self._df.rename({c: kebabize(c) for c in self._df.columns})


def underscore(word: str) -> str:
    """Make an underscored, lowercase form from the expression in the string.

    Roughly the inverse of :func:`camelize`, though edge cases (e.g.
    consecutive capitals like ``"IOError"``) do not perfectly round-trip.

    Args:
        word: The CamelCase, PascalCase or dashed string to convert.

    Returns:
        str: The snake_case form: words split at each case change, dashes turned into
            underscores, everything lower-cased.

    Example:
        Basic input -> output::

            from sportsdataverse.dl_utils import underscore

            underscore("DeviceType")
            # 'device_type'

        Round-trip caveat (capital runs do not survive)::

            from sportsdataverse.dl_utils import camelize, underscore

            camelize(underscore("IOError"))
            # 'IoError'

        See Also:
            * :func:`underscore` / :func:`kebabize` / :func:`camelize` -- the three case converters
    """

    word = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", word)

    word = re.sub(r"([a-z\d])([A-Z])", r"\1_\2", word)

    word = word.replace("-", "_")

    return word.lower()


def kebabize(word: str) -> str:
    """Make a kebab-case, lowercase form from the expression in the string.

    Sister function of :func:`underscore` -- same boundary detection, but
    emits dashes instead of underscores. Useful for URL slugs and
    hyphen-friendly schema labels.

    Args:
        word: The CamelCase, PascalCase or snake_case string to convert.

    Returns:
        str: The kebab-case form: words split at each case change, underscores turned into
            dashes, everything lower-cased.

    Example:
        Basic input -> output::

            from sportsdataverse.dl_utils import kebabize

            kebabize("DeviceType")
            # 'device-type'

            kebabize("home_team_score")
            # 'home-team-score'

        See Also:
            * :func:`underscore` / :func:`kebabize` / :func:`camelize` -- the three case converters
    """

    word = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", word)

    word = re.sub(r"([a-z\d])([A-Z])", r"\1_\2", word)

    word = word.replace("_", "-")

    return word.lower()


def camelize(string: str, uppercase_first_letter: bool = True) -> str:
    """Convert strings to CamelCase.

    Args:
        string: Input identifier in ``snake_case`` (or any underscore-
            separated form).
        uppercase_first_letter: When ``True`` (default) emit
            ``UpperCamelCase``; when ``False`` emit ``lowerCamelCase``.

    Returns:
        str: The CamelCase form.

    Example:
        Default UpperCamelCase::

            from sportsdataverse.dl_utils import camelize

            camelize("device_type")
            # 'DeviceType'

        lowerCamelCase form::

            camelize("device_type", False)
            # 'deviceType'

        Round-trip with :func:`underscore` is not lossless for capital
        runs::

            from sportsdataverse.dl_utils import underscore

            camelize(underscore("IOError"))
            # 'IoError'

        See Also:
            * :func:`underscore` / :func:`kebabize` / :func:`camelize` -- the three case converters
    """
    if uppercase_first_letter:
        return re.sub(r"(?:^|_)(.)", lambda m: m.group(1).upper(), string)
    else:
        return string[0].lower() + camelize(string)[1:]


class _ESPNResponse:
    def __init__(self, response: str, status_code: int, url: str) -> None:
        self._response = response

        self._status_code = status_code

        self._url = url

    def get_response(self) -> str:
        return self._response

    def get_dict(self) -> dict[str, Any] | list[Any] | str | int | float | bool | None:
        """Decode any JSON root, including arrays from pageless endpoints."""
        decoded: dict[str, Any] | list[Any] | str | int | float | bool | None = json.loads(self._response)
        return decoded

    def get_json(self) -> str:
        return json.dumps(self.get_dict())

    def valid_json(self) -> bool:
        try:
            self.get_dict()

        except ValueError:
            return False

        return True

    def get_url(self) -> str:
        return self._url


class _ESPNHTTP:
    espn_response = _ESPNResponse

    base_url: str | None = None

    parameters: dict[str, str | int | float | None] | None = None

    headers: dict[str, str] | None = None

    def clean_contents(self, contents: str) -> str:
        return contents

    def send_api_request(
        self,
        endpoint: str,
        parameters: dict[str, str | int | float | None],
        referer: str | None = None,
        headers: dict[str, str] | None = None,
        timeout: float | tuple[float, float] | None = None,
        raise_exception_on_error: bool = False,
    ) -> _ESPNResponse:
        if not self.base_url:
            raise Exception("Cannot use send_api_request from _HTTP class.")

        base_url = self.base_url.format(endpoint=endpoint)

        endpoint = endpoint.lower()

        self.parameters = parameters

        request_headers = self.headers if headers is None else headers
        if referer:
            if request_headers is None:
                request_headers = {}
            request_headers["Referer"] = referer

        url = None

        status_code = None

        contents = None

        # Sort parameters by key... for some reason this matters for some requests...

        sorted_params = sorted(parameters.items(), key=lambda kv: kv[0])

        if not contents:
            response = requests.get(url=base_url, params=sorted_params, headers=request_headers, timeout=timeout)

            url = response.url

            status_code = response.status_code

            contents = response.text

        contents = self.clean_contents(contents)

        data = self.espn_response(response=contents, status_code=status_code, url=url)

        if raise_exception_on_error and not data.valid_json():
            raise Exception("InvalidResponse: Response is not in a valid JSON format.")

        return data


# A-L32 / C-L59: ``ESPNHTTP`` / ``ESPNResponse`` (an nba_api-derived client) have no caller in the
# package or the workspace; every request goes through :func:`download`. Deprecated, not deleted.
_DEPRECATED = {"ESPNHTTP": _ESPNHTTP, "ESPNResponse": _ESPNResponse}


def __getattr__(name: str) -> Any:  # PEP 562: warn on access, not on import
    if name in _DEPRECATED:
        warn_deprecated(
            f"sportsdataverse.dl_utils.{name}",
            replacement="sportsdataverse.dl_utils.download()",
            since="0.2.0",
            removed_in="0.4.0",
        )
        return _DEPRECATED[name]
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
