"""Shared runtime for the international basketball flat-API families (``basketball/<lg>/``).

Every provider is wrapped politely: at least one second between two requests to the same host.
:func:`_polite_wait` is the one throttle, so a family runtime with its own transport (a signed
header, a decrypted body, an HTML page) calls it before each request instead of writing another.
:data:`SESSION` is a ``requests.Session`` whose every request waits its turn, so
``dl_utils.download()`` retries are spaced too. :func:`_get` is the plain JSON getter: the shared
``_codegen_runtime._get`` over :data:`SESSION`, with an optional proxy read from a named
environment variable (:func:`proxy_from_env`; Genius' CloudFront and the CBA host refuse
datacenter IPs). :class:`SpacedSession` is for a provider that needs a longer wait.

**Proxy.** Every request through a :class:`PoliteSession` uses the proxy in ``SDV_PY_PROXY`` when that variable is
set; ``GENIUS_PROXY`` and ``CBA_PROXY`` win for their own readers, and an empty mapping
(``proxies={}``; ``proxy={}`` on a wrapper that takes it) sends that request without one, ``HTTP_PROXY`` and
``HTTPS_PROXY`` included. A getter that looks something up first carries :func:`_one_proxy`, so the lookup takes the
call's proxy too. The variable is read before each attempt (``GENIUS_PROXY`` and ``CBA_PROXY``: once per request),
so leave it alone while requests are running. The spacing is the same with or without a proxy.
A failed or refused request is never sent again by another route: not directly, and not through a second proxy.
The proxy URL can carry credentials, so a proxied request that fails raises an error of the same class without the
transport's text, which can quote it. The ``fiba_hub`` game pages and ``pleagueofficial.com`` (``plg``) refuse the TLS of
``requests``, so they are read with :func:`_chrome_get`, under the same proxy and bot-check rules.

**HTTP 403.** A 403 is a refusal. It is not retried (:data:`RETRY_STATUSES`): the fetch raises ``AssetFetchError`` at
once, with no second route and no other client identity. A bot-check page is the same refusal under any status, 429
and 503 included (:func:`_refuse_bot_check`). ``scb`` alone asks again after a 403, once, and only when the body says
the API key was not valid: its key rotates.

**HTTP 500 policy (one rule for every family).** A 500 is retried (with the other transient statuses 429 / 502 /
503 / 504) unless the provider uses 500 for a deterministic answer, in which case retrying only adds load. Not
retried, because their refs captures show 500 for an unknown or rejected id, body or parameter: ``cba`` (a body it
dislikes), ``cebl``, ``easl`` (an unknown fixture), ``fiba_hub`` (a missing parameter), ``genius`` (the 402-byte
"A website error has occurred" page: intermittent, but sticky per URL, so an immediate retry fails too), ``hunbasket``
(a club or player address without its last part), ``ibba`` (the ASMX stack trace), ``kbl``, ``lba``, ``dbl`` (sportality),
``plg`` (both specs: an unknown id) and ``tbf``; ``tpbl`` retries 500 except on the player game log (an unknown
``division_id``). Retried: ``aba``, ``acb``, ``bleague``, ``bnxt``, ``feb``, ``lkl``, ``proa``, ``scb`` and the families on the package default
(``atrium``, ``kzs``, ``nbl_au``, ``vtb``, ``wjbl``), whose captures show no 500 for an unknown id. A new family follows
the same rule: list it here when its captures show a deterministic 500.

**Redirects.** A request that carries a credential header (``cebl`` X-Api-Key, ``bnxt`` X-Authorization, ``scb``
x-api-key / x-api-secret) goes through :data:`NOREDIRECT_SESSION`: a 3xx is never followed, so the header cannot
leave the host, and it surfaces as ``AssetFetchError`` (any non-2xx).
"""

from __future__ import annotations

import functools
import logging
import os
import threading
import time
from collections.abc import Callable, Mapping
from contextvars import ContextVar
from typing import Any, Dict, Optional
from urllib.parse import urlsplit

import requests

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._proxy_connect import ProxyHostAdapter
from sportsdataverse.dl_utils import _RETRYABLE_STATUS
from sportsdataverse.errors import AssetFetchError

__all__ = [
    "GLOBAL_PROXY_ENV",
    "MIN_INTERVAL",
    "NOREDIRECT_SESSION",
    "RETRY_STATUSES",
    "SESSION",
    "NoRedirectSession",
    "PoliteSession",
    "SpacedSession",
    "_get",
    "_polite_wait",
    "proxy_from_env",
]

#: Minimum seconds between two requests to one host (Phase B ruling: at least 1 s).
MIN_INTERVAL = 1.0
#: Statuses the shared getter retries: the package default minus 403, a refusal.
RETRY_STATUSES = frozenset(_RETRYABLE_STATUS) - {403}
#: The package-wide proxy variable; a reader's own variable wins over it.
GLOBAL_PROXY_ENV = "SDV_PY_PROXY"

#: What the running getter was given as ``proxy=`` (:func:`_one_proxy`); ``None``: nothing, so the variable decides.
_call_proxies: ContextVar[Mapping[str, str] | None] = ContextVar("sdv_basketball_call_proxies", default=None)

_last: Dict[str, float] = {}
_lock = threading.Lock()

# A proxied request logs nothing through dl_utils: its retry lines quote the transport exception,
# which can carry the proxy URL (credentials included).
_QUIET = logging.getLogger("sdv.basketball.proxied")
_QUIET.addHandler(logging.NullHandler())
_QUIET.propagate = False


def _polite_wait(url: str, min_interval: float = MIN_INTERVAL) -> None:
    """Sleep until this call's slot: slots for ``url``'s host are ``min_interval`` seconds apart, in this process.

    The slots are what is guaranteed, across threads too, so N requests take at least N - 1 intervals. A thread that
    wakes late sends late, so two sends from different threads can be closer together than their slots.

    Args:
        url: the URL about to be requested; only its host is used.
        min_interval: the spacing to enforce, in seconds.
    """
    host = urlsplit(url).netloc
    with _lock:  # reserve this call's slot, then sleep outside the lock so other hosts are not held up
        now = time.monotonic()
        slot = max(now, _last.get(host, float("-inf")) + min_interval)
        _last[host] = slot
    if slot > now:
        time.sleep(slot - now)


def _refuse_bot_check(resp: requests.Response) -> requests.Response:
    """``resp``, unless it is a bot-check page, whatever its status: that is a refusal, so no caller retries it.

    Raises:
        AssetFetchError: Cloudflare marked the answer as a challenge, or its title is the challenge page's.
    """
    marked = str((getattr(resp, "headers", None) or {}).get("cf-mitigated", "")).lower() == "challenge"
    body = getattr(resp, "content", b"")
    if marked or (isinstance(body, bytes) and b"<title>just a moment" in body[:2048].lower()):
        where = _rt._where(str(resp.url))
        raise AssetFetchError(
            f"{where} refused the request: HTTP {resp.status_code} with a bot-check page (not retried)"
        )
    return resp


def _one_proxy(getter: Callable[..., Any]) -> Callable[..., Any]:
    """Decorate a ``_get``: every request it makes, lookups included, goes by the ``proxy=`` of the call."""

    @functools.wraps(getter)
    def call(*args: Any, **kwargs: Any) -> Any:
        token = _call_proxies.set(kwargs.get("proxy"))
        try:
            return getter(*args, **kwargs)
        finally:
            _call_proxies.reset(token)

    return call


def _choose_proxies(given: Mapping[str, str] | None) -> Mapping[str, str] | None:
    """The proxies of one request: its own, the running getter's, then ``$SDV_PY_PROXY``.

    Returns:
        The mapping to send with; blank entries for "no proxy", which keep ``HTTP_PROXY`` and ``HTTPS_PROXY`` out; or
        ``None`` when nothing chose.
    """
    chosen = given if given is not None else _call_proxies.get()
    if chosen is None:
        return proxy_from_env(GLOBAL_PROXY_ENV)
    return chosen or {"http": "", "https": ""}


def _failed_through_proxy(exc: Exception) -> requests.RequestException:
    """The error to raise for ``exc``, without its text: that can quote the proxy's address and login."""
    kind: Any = type(exc) if isinstance(exc, requests.RequestException) else requests.ConnectionError
    if isinstance(exc, ValueError) and not isinstance(exc, requests.RequestException):
        kind = requests.exceptions.InvalidProxyURL  # a malformed URL, or a login outside Latin-1: never retried
    return kind(f"the request through the proxy failed ({type(exc).__name__})")


class PoliteSession(requests.Session):
    """A ``requests.Session`` whose every request first calls :func:`_polite_wait`.

    ``dl_utils.download()`` retries inside one call; handing it this session spaces every
    attempt (and records it in the per-host clock), not just the first one. A request without
    ``proxies=`` goes through ``$SDV_PY_PROXY`` when that is set; ``proxies={}`` goes direct, whatever the environment says.
    """

    def __init__(self) -> None:
        super().__init__()
        for scheme in ("https://", "http://"):
            self.mount(scheme, ProxyHostAdapter(pool_connections=16, pool_maxsize=32))

    def _wait(self, url: str) -> None:
        """Wait for the slot of ``url``'s host; a subclass with its own spacing overrides this."""
        _polite_wait(url)

    def request(self, method: str | bytes, url: str | bytes, *args: Any, **kwargs: Any) -> requests.Response:
        """Wait for ``url``'s host slot, then send the request as ``requests.Session`` does.

        Raises:
            requests.RequestException: as ``requests`` raises it. Through a proxy: the same class (``InvalidProxyURL``
                for a malformed proxy URL), with a message that names only the class, and no cause.
            AssetFetchError: the answer is a bot-check page.
        """
        self._wait(url if isinstance(url, str) else url.decode())
        proxies = _choose_proxies(kwargs.get("proxies"))
        if proxies is not None:
            kwargs["proxies"] = proxies
        if not any((proxies or {}).values()):
            return _refuse_bot_check(super().request(method, url, *args, **kwargs))
        try:
            return _refuse_bot_check(super().request(method, url, *args, **kwargs))
        except (requests.RequestException, ValueError) as exc:
            failed = _failed_through_proxy(exc)
        raise failed  # outside: no __context__


class SpacedSession(PoliteSession):
    """A polite session with its own spacing, applied to everything it sends: first tries, retries, redirect hops.

    Args:
        interval: seconds between two requests to one host.
        clock: a URL whose host's slot every request waits for, so that a provider's hosts share one clock.
    """

    def __init__(self, interval: float, clock: Optional[str] = None) -> None:
        super().__init__()
        self.interval = interval
        self.clock = clock

    def _wait(self, url: str) -> None:
        """Nothing here: :meth:`send` waits."""

    def send(self, request: requests.PreparedRequest, **kwargs: Any) -> requests.Response:
        """Wait for the slot, then send (``requests`` sends each redirect hop through here too)."""
        _polite_wait(self.clock or str(request.url), self.interval)
        return super().send(request, **kwargs)


class NoRedirectSession(PoliteSession):
    """The polite session with redirects off: a 3xx is returned, never followed (credential headers stay on-host)."""

    def request(self, method: str | bytes, url: str | bytes, *args: Any, **kwargs: Any) -> requests.Response:
        """Send the request with ``allow_redirects=False``."""
        kwargs["allow_redirects"] = False
        return super().request(method, url, *args, **kwargs)


#: The pooled, throttled session every international basketball request goes through.
SESSION = PoliteSession()
#: The same, with redirects off, for requests that carry a credential header.
NOREDIRECT_SESSION = NoRedirectSession()


def _chrome_get(url: str, **kwargs: Any) -> Any:
    """GET ``url`` once with Chrome's TLS (``curl_cffi``), for a site that answers ``requests`` with a 403 page.

    The proxy and the bot check are :class:`PoliteSession`'s. The caller waits its turn and retries.

    Args:
        url: the page URL.
        **kwargs: forwarded to ``curl_cffi.requests.get``.

    Returns:
        The ``curl_cffi`` response.

    Raises:
        ImportError: ``curl_cffi`` is not installed.
        OSError: the connection failed; through a proxy, without the transport's text.
        AssetFetchError: the answer is a bot-check page.
    """
    try:
        from curl_cffi import requests as creq
    except ImportError as exc:  # pragma: no cover - exercised only on the live path
        raise ImportError(
            f"{urlsplit(url).netloc} needs curl_cffi. Install with: pip install curl_cffi or pip install sportsdataverse[all]"
        ) from exc
    proxies = _choose_proxies(None)
    if proxies is not None:
        kwargs["proxies"] = dict(proxies)
    try:
        return _refuse_bot_check(creq.get(url, impersonate="chrome", **kwargs))
    except (OSError, ValueError) as exc:  # curl_cffi's RequestException subclasses OSError
        if not any((proxies or {}).values()):
            raise
        failed = _failed_through_proxy(exc)
    raise failed  # outside: no __context__


def proxy_from_env(*env_vars: str) -> Optional[Dict[str, str]]:
    """The ``requests`` ``proxies=`` mapping for the first of ``env_vars`` that holds a proxy URL, or ``None``.

    Args:
        *env_vars: the NAMES of the environment variables, first one first (``GENIUS_PROXY``, ``CBA_PROXY``,
            ``SDV_PY_PROXY``). A value is never logged, returned in an error or stored.

    Returns:
        ``{"http": url, "https": url}``, or ``None`` when every variable is unset or blank.
    """
    url = next((value for value in (os.environ.get(name, "").strip() for name in env_vars) if value), "")
    return {"http": url, "https": url} if url else None


def _fetch_json(url: str, params: Optional[dict] = None, *, proxy_env: Optional[str] = None, **kwargs: Any) -> Any:
    """GET ``url`` as JSON; every attempt waits at least :data:`MIN_INTERVAL` after its host's last.

    A runtime that reads its own envelope calls this and carries ``_rt._no_content_is_empty`` on its ``_get``;
    everything else calls :func:`_get`.

    Args:
        url: fully-built request URL.
        params: query-string parameters; ``None`` values are dropped.
        proxy_env: name of an environment variable holding a proxy URL; used when set.
        **kwargs: forwarded to :func:`sportsdataverse._codegen_runtime._get`; ``session``
            defaults to :data:`SESSION`, ``retry_statuses`` to :data:`RETRY_STATUSES`.

    Returns:
        The parsed JSON body.

    Raises:
        _NoContent: the host answered 204 / 205; the calling runtime's ``_get`` turns it into ``{}``.
        NoDataError: the host answered 404.
        ValueError: the host answered 400 / 422.
        AssetFetchError: any other failed fetch. Through a proxy the message names the variable
            and the cause class only, never the proxy URL.
    """
    kwargs.setdefault("session", SESSION)
    kwargs.setdefault("retry_statuses", RETRY_STATUSES)
    proxy = proxy_from_env(proxy_env) if proxy_env else None
    # A 204 / 205 raises _NoContent: every caller's ``_get`` carries ``_no_content_is_empty`` (EX-SYNC-a).
    if proxy is None:
        return _rt._get(url, params, transport=_rt._no_content_transport(), **kwargs)
    kwargs.setdefault("proxy", proxy)
    kwargs.setdefault("logger", _QUIET)
    try:  # the shared getter: drops None params and maps a ``json`` body to download's ``json_body``
        return _rt._get(url, params, transport=_rt._no_content_transport(), **kwargs)
    except AssetFetchError as exc:
        cause = type(exc.__cause__).__name__ if exc.__cause__ is not None else "a non-2xx or unreadable answer"
        raise AssetFetchError(f"{_rt._where(url)}: the fetch through {proxy_env} failed ({cause})") from None


@_rt._no_content_is_empty
def _get(url: str, params: Optional[dict] = None, *, proxy_env: Optional[str] = None, **kwargs: Any) -> Any:
    """GET ``url`` as JSON (:func:`_fetch_json`); a 204 / 205 returns ``{}``, as from the shared chokepoints."""
    return _fetch_json(url, params, proxy_env=proxy_env, **kwargs)
