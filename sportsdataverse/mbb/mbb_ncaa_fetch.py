"""Cache-first, proxy-bound fetch layer for stats.ncaa.org (Phase 5f, Task 5f.1).

**Provenance.** Unlike Phases 5a-5e, this module has no Scala (cbb-explorer)
counterpart to port -- the upstream project relied on an external HTTrack
crawl for its HTML fixtures, not a library-level fetch layer. This is
therefore **original sdv-py code**; no cbb-explorer / Apache-2.0 attribution
line applies. It graduates the transport proven in ``dev/ncaa_proxy.py`` (see
``dev/phase5-ncaa-proxy-proof.md`` for the live proof) into a proper library
module, following two **binding user directives** (Saiem, 2026-07-03 /
2026-07-06) that this module's tests assert structurally rather than assume:

1. **Every stats.ncaa.org request routes through a configured proxy.**
   stats.ncaa.org is IP-ban-happy; there is deliberately **no direct-fetch
   mode**. :meth:`NcaaFetcher.fetch_html` raises a clear ``RuntimeError`` if
   no proxy is configured (a setup error; a failed fetch raises
   ``AssetFetchError`` and a real 404 ``NoDataError``) (:func:`test_no_proxy_configured_raises
   <tests.mbb.test_mbb_ncaa_fetch>` in the test module pins this down).
2. **Cache-by-default / fetch-once.** Every fetched page is written to a
   local cache before being returned; every fetch checks the cache first and
   only ``force=True`` re-fetches. A cache hit makes **zero** transport
   calls -- also structurally tested.
3. **Creds hygiene.** This module never reads ``.Renviron``, never hardcodes
   credentials, and never logs them. Config enters via explicit constructor
   args, ``update_config()``, or ``SDV_PY_NCAA_*`` / ``SDV_PY_PROXYBONANZA_*``
   env vars (mirroring ``sportsdataverse/nfl/config.py``'s pattern). The
   ``.Renviron`` convenience reader stays dev-only in ``dev/ncaa_proxy.py``.
   :class:`NcaaFetchConfig`'s ``__repr__`` redacts key/password material.

Transport is `curl_cffi <https://github.com/lexiforest/curl_cffi>`_ with
``impersonate="chrome"`` (stats.ncaa.org TLS/JA3-blocks plain ``requests``,
the same reason ``sportsdataverse/nba/nba_stats_runtime.py`` uses it for
stats.nba.com) -- a **lazy optional import** so importing this module never
requires ``curl_cffi`` to be installed; only the real (non-injected) HTTP
path does. Tests inject a fake transport and never touch the network.

Cache-key scheme: ``{cache_dir}/stats.ncaa.org/{path-segments}/{last}.html``,
mirroring the URL path as nested directories. A query string (e.g. box score
``?period_no=2``) cannot be a directory component, so it is appended,
sanitized, to the final filename: ``..._{safe_query}.html`` where unsafe
characters are replaced with ``_`` -- deterministic and collision-free across
distinct query strings for the same base path. See :func:`cached_path`.

URL shapes (path builders): the modern/legacy split follows stats.ncaa.org's
confirmed dual team-id scheme (hoopR's ``ncaa_mbb_data.R`` documents legacy
``/team/{team_id}/{season_id}`` vs modern ``/teams/{season_team_id}``) plus
the play-by-play/box-score shapes named directly in the Phase 5f plan's
Task 5f.2 live-proof probe list. The roster/schedule shapes below follow the
same modern/legacy convention by analogy but are **not yet independently
confirmed live** (stats.ncaa.org's exact roster path was not in any indexed
source) -- the live proof should confirm or correct them; this is
fetch-layer plumbing, not a parser, so a wrong path is a one-line fix later.

**Two transports, by page class (proven live 2026-07-07, Task 5f.2/5f.3).**
stats.ncaa.org splits into un-challenged pages and Akamai-``bm-verify``-gated
game-detail pages, so there are two transports:

* **Un-challenged pages** -- landing/index/team pages: ``/`` (~20 KB),
  ``/team/{id}`` (~17 KB), ``/season_divisions`` (~10 KB). The default
  ``curl_cffi`` transport (Chrome-impersonation, **proxy-bound** per directive
  1) fetches these directly.
* **Game-detail pages** (``.../play_by_play``, ``.../individual_stats``,
  ``.../box_score``) -- behind an Akamai BotManager ``bm-verify`` JS
  proof-of-work. ``curl_cffi`` clears the TLS/JA3 edge but **cannot** run the
  sensor. **The suggested method here is the browser transport**
  (:func:`playwright_transport` / :meth:`NcaaFetcher.with_browser`): a real
  Chromium driven by Playwright in **Chrome new-headless** (``--headless=new``)
  clears the challenge, then serves the raw server HTML the Phase 5a-5e parsers
  consume. It runs fully headless (no window); a real GPU is NOT required.

**Three load-bearing details, all required together (re-established live 2026-07-16
after Akamai tightened -- the earlier "anti-detect is unnecessary" note was
FALSIFIED).** (1) **new-headless** (``--headless=new``) -- the default
``headless=True``/old ``headless_shell`` is what leaks, and new-headless is the
mode every live run here has used. (2) **patchright, not vanilla Playwright** -- vanilla Playwright leaks
``navigator.webdriver=true`` + the ``Runtime.enable`` CDP tell and gets
*challenged*; patchright patches both. (3) **a real Chrome ``user_agent``** --
new-headless otherwise reports ``HeadlessChrome`` in ``navigator.userAgent``, the
single tell that broke every prior attempt. With all three + a **residential** IP
(datacenter gets an instant edge 403 regardless of browser), bm-verify clears
(proven: 10-game canary, real 100 KB+ pages, ~11 s/page warm).

**A real GPU is NOT one of the tells** (measured 2026-08-02; this corrects an
earlier claim in this docstring that a SwiftShader host "is re-detected"). On a
virtio-GPU droplet Chrome falls back to
``ANGLE (Google, Vulkan 1.3.0 (SwiftShader Device (Subzero)), SwiftShader driver)``
and bm-verify clears normally -- **342 bundles captured with zero challenge
failures and zero bans**. The WebGL renderer string is not part of the check; the
load-bearing tells are (2) and (3) above. Do not buy a GPU host or a managed
browser for this. The real cost of software rendering is throughput, not
detection: it is CPU-heavy, so 8 concurrent workers on 8 cores scale at only
~46%. Source: ``ncaa-mbb-hoops-raw/docs/SCRAPING_NOTES.md`` section 2026-08-02.

**patchright stays an OPTIONAL import** (lazy, like ``curl_cffi``): importing
this module never requires it; only :func:`playwright_transport` does, with a
clear ``ImportError`` + install hint on first use. Game-id **discovery**
(scoreboards / ``teams/{id}/game_by_game`` are JS-rendered, no server-side ids)
also needs the browser and remains a producer/scraper concern. The offline
fixture oracle (Phases 5a-5e) is the validated parse path. See
``dev/phase5f-live-proof.md`` for the full live characterization + matrix.
"""

from __future__ import annotations

import json
import logging
import math
import os
import random
import re
import shutil
import time
import uuid
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Callable, Optional
from urllib.parse import urlsplit

from sportsdataverse.errors import AssetFetchError, NoDataError, NotAvailableYetError
from sportsdataverse.mbb._ncaa_browser_profiles import (
    _OWNER_FILE,
    _PROFILE_PREFIX,
    _keep_shared_files,
    _seed_shared_files,
    _sweep_orphan_profiles,
)


logger = logging.getLogger(__name__)

NCAA_HOST = "stats.ncaa.org"
NCAA_HOST_URL = f"https://{NCAA_HOST}"

# Substrings observed (or generically expected) in stats.ncaa.org's
# ban/rate-limit/WAF responses. A 200 status with one of these markers present
# is treated as a failed fetch so the caller rotates proxies rather than caching
# a ban page. Markers must be WAF-specific phrases: a bare ``"blocked"`` is a
# false-positive landmine on real content -- basketball play-by-play says
# "layup blocked", so the marker is the full WAF phrase "you have been blocked".
_BAN_MARKERS = (
    "access denied",
    "forbidden",
    "you have been blocked",
    "ip has been blocked",
    "captcha",
    "cf-browser-verification",
    "attention required",
    "rate limit",
)

# An unsolved bm-verify has TWO observed shapes, because Akamai answers a
# navigation differently from an in-page fetch:
#   * navigation  -> the full ~2.3 KB interstitial carrying the sensor markers
#                    (this is what curl_cffi sees, with no cookie at all).
#   * in-page XHR -> a THIN stub when ``_abck`` is missing/invalid. Observed
#                    live as a 15-byte body: just ``NCAA Statistics``.
# The stub carries no markers and no ban text, so marker-matching alone misses
# it -- which is how unsolved challenges were mistaken for successful fetches.
# Any stats.ncaa.org page worth having is >= 10 KB (game pages run 100 KB+), so
# a sub-1 KB body is never content.
_CHALLENGE_MARKERS = ("bm-verify", "_abck")
_CHALLENGE_MAX_BYTES = 20000
_MIN_CONTENT_BYTES = 1000

PoolTransport = Callable[[str, "dict[str, str]"], "tuple[int, str]"]
FetchTransport = Callable[[str, "dict[str, str]", "dict[str, str]"], "tuple[int, str]"]


@dataclass
class NcaaFetchConfig:
    """Runtime configuration for the stats.ncaa.org fetch layer.

    Exactly one proxy source should be configured: either a single explicit
    ``proxy_url`` (``http://login:password@ip:port``), or a ProxyBonanza pool
    via ``proxybonanza_key`` + ``proxybonanza_pkg`` (resolved lazily by
    :class:`NcaaFetcher` via :func:`load_proxybonanza_pool`). Leaving both
    unset is valid at construction time -- it simply means every
    :meth:`NcaaFetcher.fetch_html` call that misses cache will raise (the
    binding no-direct-fetch directive).

    Example:
        Inspect defaults via ``get_config()``::

            from sportsdataverse.mbb.mbb_ncaa_fetch import get_config
            cfg = get_config()
            cfg.cache_dir     # ~/.sportsdataverse/ncaa_cache
            cfg.impersonate   # "chrome"

        Configure a single proxy explicitly (rarely needed -- prefer
        ``update_config`` or the env vars)::

            from sportsdataverse.mbb.mbb_ncaa_fetch import NcaaFetchConfig
            cfg = NcaaFetchConfig(proxy_url="http://user:pass@1.2.3.4:8080")
    """

    # Optional[Path] (not a bare Path default) so the generated __repr__ /
    # Sphinx signature stays JSX-safe -- same rationale as
    # sportsdataverse/nfl/config.py's NflConfig.cache_dir. Always concrete
    # after __post_init__.
    cache_dir: Optional[Path] = None
    proxy_url: Optional[str] = None
    proxybonanza_key: Optional[str] = None
    proxybonanza_pkg: Optional[str] = None
    timeout: int = 45
    impersonate: str = "chrome"
    max_retries: int = 2
    # Seconds to sleep between proxy-rotation attempts (retry path only);
    # paces a ban wave instead of bursting the pool.
    rotation_backoff: float = 1.0
    # PROACTIVE rotation: advance to the next proxy after this many successful
    # fetches (0 = never rotate until something fails). stats.ncaa.org bans per
    # IP and those bans are PERMANENT -- IPs are a consumable budget, so the
    # goal is to never burn one. A single IP was observed serving ~4200 requests
    # before degrading; spreading a season (~11.7k requests) over a 50-proxy
    # pool at 200/proxy keeps every IP an order of magnitude under that.
    rotate_every: int = 200
    # stats.ncaa.org Terms-gate refusals come in windows (2026-09-25: ~10 min after
    # a burst of acceptances). On one, wait this many seconds and retry the fetch,
    # up to terms_retries times, instead of failing a long run on the first one.
    terms_backoff: float = 300.0
    terms_retries: int = 3
    # Injection point for tests / alternate transports. ``None`` -> the real
    # curl_cffi-backed transport built lazily by NcaaFetcher.
    transport: Optional[FetchTransport] = None

    def __post_init__(self) -> None:
        if self.cache_dir is None:
            self.cache_dir = Path.home() / ".sportsdataverse" / "ncaa_cache"

    def __repr__(self) -> str:
        """Redact key/password/proxy-auth material -- never log secrets."""
        return (
            "NcaaFetchConfig("
            f"cache_dir={self.cache_dir!r}, "
            f"proxy_url={_redact_proxy_url(self.proxy_url)}, "
            f"proxybonanza_key={'<redacted>' if self.proxybonanza_key else None!r}, "
            f"proxybonanza_pkg={self.proxybonanza_pkg!r}, "
            f"timeout={self.timeout}, impersonate={self.impersonate!r}, "
            f"max_retries={self.max_retries}, "
            f"rotation_backoff={self.rotation_backoff}, "
            f"rotate_every={self.rotate_every}, "
            f"terms_backoff={self.terms_backoff}, terms_retries={self.terms_retries}, "
            f"transport={'<custom>' if self.transport else None})"
        )


# ``://login:password@`` anywhere in free text (an exception message, say).
_NETWORK_CODE = re.compile(r"^net::ERR_[A-Z_]{1,64}\b")


def _redact_proxy_url(url: Optional[str]) -> str:
    """Mask ``login:password`` in a ``http://login:password@host:port`` URL."""
    if not url:
        return "None"
    m = re.match(r"^(https?://)[^:@/]+:[^@/]+@(.+)$", url)
    if m:
        return f"{m.group(1)}<redacted>:<redacted>@{m.group(2)}"
    return "<redacted>"


def _from_env() -> NcaaFetchConfig:
    """Build an ``NcaaFetchConfig`` from ``SDV_PY_NCAA_*`` / ``SDV_PY_PROXYBONANZA_*``.

    Precedence at runtime is: explicit ``update_config()`` > env var >
    default. Invalid ints are silently ignored (a typo in a shell rc file
    should not break imports); inspect ``get_config()`` to see the effective
    value.
    """
    cfg = NcaaFetchConfig()
    if (v := os.environ.get("SDV_PY_NCAA_CACHE_DIR")) is not None:
        cfg.cache_dir = Path(v).expanduser()
    if (v := os.environ.get("SDV_PY_NCAA_PROXY_URL")) is not None:
        cfg.proxy_url = v
    if (v := os.environ.get("SDV_PY_PROXYBONANZA_KEY")) is not None:
        cfg.proxybonanza_key = v
    if (v := os.environ.get("SDV_PY_PROXYBONANZA_PKG")) is not None:
        cfg.proxybonanza_pkg = v
    if (v := os.environ.get("SDV_PY_NCAA_TIMEOUT")) is not None:
        try:
            cfg.timeout = int(v)
        except ValueError:
            pass
    if (v := os.environ.get("SDV_PY_NCAA_IMPERSONATE")) is not None:
        cfg.impersonate = v
    if (v := os.environ.get("SDV_PY_NCAA_ROTATION_BACKOFF")) is not None:
        try:
            parsed = float(v)
        except ValueError:
            parsed = None
        # Reject non-finite values (inf/nan): they would reach time.sleep() on
        # the retry path and raise OverflowError/ValueError.
        if parsed is not None and math.isfinite(parsed):
            cfg.rotation_backoff = parsed
    if (v := os.environ.get("SDV_PY_NCAA_ROTATE_EVERY")) is not None:
        try:
            cfg.rotate_every = int(v)
        except ValueError:
            pass
    if (v := os.environ.get("SDV_PY_NCAA_TERMS_BACKOFF")) is not None:
        try:
            backoff = float(v)
        except ValueError:
            backoff = None
        if backoff is not None and math.isfinite(backoff):
            cfg.terms_backoff = backoff
    if (v := os.environ.get("SDV_PY_NCAA_TERMS_RETRIES")) is not None:
        try:
            cfg.terms_retries = int(v)
        except ValueError:
            pass
    return cfg


_config: NcaaFetchConfig = _from_env()


def get_config() -> NcaaFetchConfig:
    """Return the live ``NcaaFetchConfig`` singleton.

    Returns:
        NcaaFetchConfig: The live singleton (``cache_dir``, ``proxy_url``, the ProxyBonanza
            settings, ``timeout``, ``impersonate``, ``max_retries`` and the rotation / Terms-gate
            backoffs, ``transport``).

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_ncaa_fetch import get_config
            cfg = get_config()
            print(cfg.cache_dir, cfg.timeout)
    """
    return _config


def update_config(**kwargs: object) -> NcaaFetchConfig:
    """Update the active config in place.

    Args:
        **kwargs: Field name -> new value pairs (``NcaaFetchConfig`` fields).

    Returns:
        The (mutated) global config object.

    Raises:
        ValueError: If a passed key does not correspond to a field.

    Example:
        Point the fetch layer at a single explicit proxy::

            from sportsdataverse.mbb.mbb_ncaa_fetch import update_config
            update_config(proxy_url="http://user:pass@1.2.3.4:8080")
    """
    global _config
    for key, value in kwargs.items():
        if not hasattr(_config, key):
            raise ValueError(f"Unknown config key: {key!r}")
        if key == "cache_dir" and isinstance(value, str):
            value = Path(value).expanduser()
        setattr(_config, key, value)
    return _config


def reset_config() -> NcaaFetchConfig:
    """Reset the active config to its env-var-derived defaults.

    Returns:
        NcaaFetchConfig: The live singleton, now holding the env-var-derived defaults again.

    Example:
        Restore defaults after a session of tweaks::

            from sportsdataverse.mbb.mbb_ncaa_fetch import update_config, reset_config
            update_config(timeout=5)
            reset_config()
    """
    global _config
    _config = _from_env()
    return _config


def _default_pool_transport(url: str, headers: "dict[str, str]") -> "tuple[int, str]":
    try:
        import curl_cffi
    except ImportError as exc:  # pragma: no cover - exercised only on the live path
        raise ImportError(
            "Loading the ProxyBonanza pool requires curl_cffi. Install with: "
            "pip install curl_cffi or pip install sportsdataverse[all]"
        ) from exc
    r = curl_cffi.get(url, headers=headers, timeout=30, impersonate="chrome")
    return r.status_code, r.text


def load_proxybonanza_pool(
    api_key: str,
    pkg: str,
    *,
    transport: Optional[PoolTransport] = None,
) -> "list[str]":
    """Resolve a ProxyBonanza package into a list of ``http://login:pass@ip:port`` URLs.

    Graduated from ``dev/ncaa_proxy.py``'s ``load_proxy_pool`` -- same
    endpoint shape, minus the ``.Renviron`` reader (creds are now explicit
    params, per the creds-hygiene directive).

    Endpoint: ``GET https://api.proxybonanza.com/v1/userpackages/{pkg}.json``
    with header ``Authorization: {api_key}``. Response shape::

        {"data": {"login": "...", "password": "...",
                  "ippacks": [{"ip": "1.2.3.4", "port_http": 8080}, ...]}}

    Args:
        api_key: ProxyBonanza API key.
        pkg: ProxyBonanza package id.
        transport: Injectable ``(url, headers) -> (status, text)`` callable
            for offline testing. Defaults to a curl_cffi GET.

    Returns:
        One ``http://login:password@ip:port`` URL per IP in the package.

    Raises:
        ValueError: HTTP 400 / 422 (the request itself is wrong).
        AssetFetchError: Any other non-200 response, or a 200 whose body is not
            the package JSON (an error or HTML page).

    Example:
        Offline (injected transport)::

            def fake(url, headers):
                return 200, '{"data": {"login": "u", "password": "p", "ippacks": []}}'
            pool = load_proxybonanza_pool("key", "pkg", transport=fake)
    """
    url = f"https://api.proxybonanza.com/v1/userpackages/{pkg}.json"
    _transport = transport or _default_pool_transport
    status, text = _transport(url, {"Authorization": api_key})
    if status in (400, 422):
        # The request itself is wrong (repo-wide rule); a 404 or 401 stays a failed setup fetch below.
        raise ValueError(f"api.proxybonanza.com rejected /v1/userpackages/{pkg}.json: HTTP {status}")
    if status != 200:
        raise AssetFetchError(f"ProxyBonanza pool fetch failed: status={status}")
    try:
        data = json.loads(text)["data"]
        login, password = data["login"], data["password"]
        return [f"http://{login}:{password}@{pk['ip']}:{pk['port_http']}" for pk in data["ippacks"]]
    except (ValueError, KeyError, TypeError):
        # Never chain: the JSONDecodeError's .doc is the whole body, which may carry creds.
        pass
    raise AssetFetchError(f"ProxyBonanza pool fetch returned a 200 that is not the package JSON ({len(text)} bytes)")


def _ban_check(text: str) -> str:
    """Return ``"clean"`` or ``"BAN-SUSPECT:<marker>"`` for a response body."""
    low = text.lower()
    for marker in _BAN_MARKERS:
        if marker in low:
            return f"BAN-SUSPECT:{marker}"
    return "clean"


def _is_challenge(text: str) -> bool:
    """Is *text* an UNSOLVED ``bm-verify`` response -- neither content nor a ban?

    The third response class, and the one that used to slip through: an unsolved
    challenge is HTTP 200 and carries no ban marker, so :func:`_ban_check` calls
    it ``"clean"`` and the fetch layer returned it as a successful fetch. Callers
    then rejected it as too-small/table-less while the fetcher, believing it had
    succeeded, never re-solved and never rotated -- so a single failed solve
    turned into an unbounded run of useless requests.

    Both observed shapes are caught:

    * the ~2.3 KB navigation interstitial (matched by sensor marker + size), and
    * the THIN in-page-fetch stub returned when ``_abck`` is invalid -- observed
      live as 15 bytes of ``NCAA Statistics``, which carries no marker at all and
      is only detectable by size.
    """
    if not text or len(text) > _CHALLENGE_MAX_BYTES:
        return False
    low = text.lower()
    return any(marker in low for marker in _CHALLENGE_MARKERS)


#: The whole body of a contest tab with nothing behind it yet: "Box score not available" (23 bytes),
#: "Play by play not available" (26), seen live 2026-11-03 on scheduled-but-unplayed MBB contests.
#: Only a contest tab's own name is accepted, so "Service not available" stays a failed response.
#: ponytail: only the first two were seen live, the others are the site's tab labels; an unknown phrasing
#: just falls back to the stub rule.
_NOT_AVAILABLE_RE = re.compile(
    r"^\s*(?:box score|play by play|(?:individual|team|situational) stats|officials|umpires|drives) not available\.?\s*$",
    re.I,
)


def _is_not_available(text: str) -> bool:
    """Is *text* stats.ncaa.org's "<tab> not available" answer, the whole body and nothing else?

    It is an answer, not a challenge: re-solving or rotating proxies cannot change it, and the
    size rule in :func:`_browser_response_unsolved` would otherwise read it as an unsolved stub
    and relaunch the browser until the pool is exhausted (about 620 KB of proxy traffic each).
    """
    return bool(text) and len(text) < 200 and _NOT_AVAILABLE_RE.match(text) is not None


#: A deleted contest's whole body (HTTP 200): 57 bytes with the id (MBB 6646892, 2026-11-12), or bare 17-byte
#: ``Contest not found`` (officials, team_stats, individual_stats of MBB 6634732, 2026-12-05; swept the proxy pool).
_NOT_FOUND_RE = re.compile(r"^\s*Contest not found(?:\s+Couldn't find Contest with 'id'=\d+)?\s*$")


def _is_not_found(text: str) -> bool:
    """Is *text* stats.ncaa.org's "Contest not found" answer, the whole body and nothing else?

    A deleted contest, so a definite answer like :func:`_is_not_available`: every proxy gets the
    same body, and reading it as an unsolved stub halted every MBB capture from 2026-11-01 on.
    """
    return bool(text) and len(text) < 200 and _NOT_FOUND_RE.match(text) is not None


def _answer_error(url: str, text: str) -> "NotAvailableYetError | NoDataError | None":
    """The error a 200 *text* that is a definite "nothing here" answer means, else ``None``.

    Not played / not posted is :class:`NotAvailableYetError` (retry another night); a deleted
    contest is :class:`NoDataError` (never coming). Neither rotates: no proxy answers otherwise.
    """
    if _is_not_available(text):
        return NotAvailableYetError(f"stats.ncaa.org has nothing at {url} yet: {text.strip()!r}")
    if _is_not_found(text):
        return NoDataError(f"stats.ncaa.org has no such contest at {url}: {text.strip()!r}")
    return None


def _browser_response_unsolved(text: str) -> bool:
    """Did an in-page browser fetch come back UNSOLVED?

    Only the browser transport may use this. It knows two things the generic
    fetch layer does not: the response came from an in-page ``fetch()`` against
    stats.ncaa.org, and every page worth having there is >= 10 KB. That licenses
    the size test which catches the marker-less thin stub (15 bytes observed).
    :func:`_is_challenge` deliberately does NOT apply a size floor -- it judges
    responses from every transport, where a small body may be legitimate.
    """
    if _is_not_available(text) or _is_not_found(text):
        return False  # an answer, not a stub: every transport hands it to the fetch layer
    return _is_challenge(text) or not text or len(text) < _MIN_CONTENT_BYTES


def _is_session_denied(status: int, text: str) -> bool:
    """Did Akamai's edge refuse this browser session (HTTP 403 "Access Denied")?

    Checked before :func:`_browser_response_unsolved`, whose size rule would otherwise
    read the ~400-byte denial page as an unsolved challenge and re-solve the same
    session. The edge serves this page both to a client that never solved the
    challenge (tests/fixtures/ncaa/capture/README.md) and, live 2026-10-30, to a
    solved session after some pages, when a fresh context on the same IP is served
    again. Either way a fresh context is the remedy. The page cannot tell a refused
    session from a refused IP.

    Only a body under :data:`_MIN_CONTENT_BYTES` qualifies: that is all the size rule
    ever misread. A full-size 403 ban page is still returned, so the fetch layer
    retires the proxy as it always did.
    """
    return status == 403 and len(text) < _MIN_CONTENT_BYTES and _ban_check(text) != "clean"


def _cached_page_usable(text: str) -> bool:
    """Is a CACHED body a real page, not a challenge shell, stub or Terms gate?

    A cache hit makes zero transport calls, so a shell that reached the cache
    (an older fetcher, a copied tree, a transport that returned it) would be
    served forever and every parser would read 0 rows for that game. The size
    floor is safe here (every stats.ncaa.org page worth caching is >= 10 KB) and
    also rejects the ~400-byte Akamai "Access Denied" page.
    """
    return len(text) >= _MIN_CONTENT_BYTES and not _is_challenge(text) and not _is_terms_gate(text)


def _normalize_path(path_or_url: str) -> str:
    """Strip a ``https://stats.ncaa.org/...`` URL down to its bare path+query.

    Accepts a bare path (``"contests/123/play_by_play"``, leading ``/``
    optional) or a full URL for ``stats.ncaa.org`` only.

    Raises:
        ValueError: *path_or_url* is a full URL for a different host.
    """
    if path_or_url.startswith("http://") or path_or_url.startswith("https://"):
        parsed = urlsplit(path_or_url)
        if parsed.netloc != NCAA_HOST:
            raise ValueError(f"NcaaFetcher only fetches {NCAA_HOST!r}; got host {parsed.netloc!r}")
        path = parsed.path.lstrip("/")
        return f"{path}?{parsed.query}" if parsed.query else path
    return path_or_url.lstrip("/")


# Query-string characters kept as-is in a cache filename; everything else
# becomes "_". Deterministic across runs and collision-free for the query
# shapes this fetcher builds (``period_no=2``, etc.).
_QUERY_SAFE_RE = re.compile(r"[^A-Za-z0-9=&_.-]")


def cached_path(path: str, *, cache_dir: Optional[Path] = None) -> Path:
    """Return the on-disk cache file path for *path*, without touching it.

    Layout: ``{cache_dir}/stats.ncaa.org/{dirs...}/{last}.html``, where the
    URL path's ``/``-separated segments become nested directories and a
    query string is folded into the final filename as ``__{safe_query}.html``
    (unsafe characters replaced with ``_``). Two different query strings for
    the same base path therefore always produce two distinct cache files.

    Args:
        path: The stats.ncaa.org URL path (with its query string, if any).
        cache_dir: The cache root; the active config's ``cache_dir`` when None.

    Returns:
        pathlib.Path: Where the page's HTML is (or would be) cached. The file need not exist.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_ncaa_fetch import cached_path
            cached_path("contests/4690813/play_by_play")
            # .../stats.ncaa.org/contests/4690813/play_by_play.html
            cached_path("contests/4690813/box_score?period_no=2")
            # .../stats.ncaa.org/contests/4690813/box_score__period_no=2.html
    """
    root = cache_dir if cache_dir is not None else get_config().cache_dir
    assert root is not None  # always concrete after NcaaFetchConfig.__post_init__
    norm = _normalize_path(path)
    base, _, query = norm.partition("?")
    base = base.strip("/")
    segments = base.split("/") if base else ["index"]
    suffix = f"__{_QUERY_SAFE_RE.sub('_', query)}" if query else ""
    segments[-1] = f"{segments[-1]}{suffix}.html"
    return Path(root, NCAA_HOST, *segments)


def is_cached(path: str, *, cache_dir: Optional[Path] = None) -> bool:
    """Return whether *path* already has a cache file on disk.

    Args:
        path: The stats.ncaa.org URL path (with its query string, if any).
        cache_dir: The cache root; the active config's ``cache_dir`` when None.

    Returns:
        bool: True when :func:`cached_path` already exists on disk.
    """
    return cached_path(path, cache_dir=cache_dir).exists()


# The in-page fetch that returns the RAW server HTML (not the post-JS DOM the
# parsers would choke on) while carrying the browser's bm-verify-solved cookies.
_RAW_FETCH_JS = (
    "async (u) => { const r = await fetch(u, {credentials:'include'}); "
    "return {status: r.status, text: await r.text()}; }"
)

# Since 2026-09-22 stats.ncaa.org answers every stats page with a Terms and
# Conditions form until the session accepts it (POST /stats_terms: Rails
# authenticity_token + a per-page nonce + the checkbox's token value). The form
# page is ~19 KB, so it clears _MIN_CONTENT_BYTES and reads as content unless
# caught -- it silently emptied every schedule master from 2026-09-22 on.
# Two independent markers, so a changed form action (absolute URL, a sub-path)
# cannot turn the gate back into "content" the way it first did on 2026-09-22.
_STATS_TERMS_MARKERS = ("/stats_terms", 'id="terms_accepted"')


def _is_terms_gate(text: str) -> bool:
    return any(marker in text for marker in _STATS_TERMS_MARKERS)


# The server rejects an acceptance submitted too soon after the gate renders.
# Measured live 2026-09-25 (one fresh proxy per try): 0 s -> 0/7 accepted,
# ~3 s -> 2/8, 10 s -> 7/7.
_TERMS_DWELL_MS = 10_000
# Failed click-throughs tolerated per fetch before the form, not the proxy, is
# the likely cause (see _get_with_rotation).
_ACCEPT_FAILURES_MAX = 3
_SERVER_ERRORS_MAX = 3  # likewise for clean HTTP 5xx answers: then the page is broken, not the proxy


class _PageServerError(AssetFetchError):
    """stats.ncaa.org answered a page with HTTP 5xx on several proxies (baseball 2012 contest 780704,
    2026-11-26). Still a failed fetch, but the session is healthy: a capture loop can move on."""


class _ServerErrorAnswer(RuntimeError):
    """One clean HTTP 5xx on this proxy: rotated on, and counted per fetch like _TermsAcceptError."""


def _is_server_error(status: int, text: str) -> bool:
    """Is this a 5xx the origin itself sent (no ban marker, no challenge)? The same from every proxy."""
    return status >= 500 and _ban_check(text) == "clean" and not _is_challenge(text)


class _TermsGateError(AssetFetchError):
    """stats.ncaa.org served its Terms gate and it could not be passed. A fresh
    proxy/browser does not get past it, so the fetch layer never rotates on it."""


class _TermsAcceptError(RuntimeError):
    """A Terms click-through failed on this proxy (a tunnel error, a truncated or
    changed form). An ordinary transport error -- the fetch layer rotates -- but
    counted per fetch, so a form that fails on every proxy stops early."""


class _TermsRefusedError(_TermsGateError):
    """The server refused a well-formed acceptance -- the one recoverable case
    (refusals come in windows), which ``fetch_html`` backs off and retries."""


_SESSION_ID_RE = re.compile(r"(-session-)[A-Za-z0-9]+")


def _fresh_session(username: str | None) -> str | None:
    """*username* with a new ``-session-<id>``, for vendors (Decodo) that pin the exit IP to that id.

    Called at every browser launch, so a relaunch never lands on an IP this or any other worker was denied on.
    A username without the field is returned as is: its exit IP is the port's, and only another port changes it.
    """
    return _SESSION_ID_RE.sub(lambda m: m[1] + uuid.uuid4().hex[:12], username) if username else username


class _SessionDeniedError(RuntimeError):
    """Akamai refused this browser session (see :func:`_is_session_denied`). An
    ordinary transport error: the fetch layer rotates on it and does not retire the
    proxy. The observed denials follow the session, and the ~400-byte page was never
    retired before either."""


# Failures that, on this many proxies in one fetch, are the page's and not the proxy's: raise the
# paired error instead of sweeping the pool (~1 h per URL at 50 proxies, ~2.5 h at 200).
_STOP_AFTER: dict[type[Exception], tuple[int, type[AssetFetchError]]] = {
    _TermsAcceptError: (_ACCEPT_FAILURES_MAX, _TermsGateError),
    _ServerErrorAnswer: (_SERVER_ERRORS_MAX, _PageServerError),
}


# Chromium's error for an in-page fetch() that died at the network layer. A
# residential exit drops the odd request (seen ~once per 15 min at 8 shards), and
# rotating on it relaunches the browser AND spends a fresh Terms acceptance from
# the site-wide budget -- so retry once on the same page first. A second drop in a
# row is the proxy, and raises (rotates) exactly as before.
_DROPPED_FETCH = "TypeError: Failed to fetch"


def _browser_error(exc: Exception) -> bool:
    """Recognize browser exceptions without requiring either optional driver."""
    return isinstance(exc, RuntimeError) or type(exc).__module__.partition(".")[0] in {"patchright", "playwright"}


def _retryable_transport_error(exc: Exception) -> bool:
    """Only rotate for a known interruption or one of the fetcher's bounded errors."""
    if isinstance(exc, (ConnectionError, TimeoutError, _SessionDeniedError, _ServerErrorAnswer, _TermsAcceptError)):
        return True
    if not _browser_error(exc):
        return False
    message = str(exc)
    return (
        _DROPPED_FETCH in message
        or "net::ERR_" in message
        or "Target page, context or browser has been closed" in message
        or message.startswith("bm-verify not passed after ")
        or type(exc).__name__ == "TimeoutError"
    )


def _response(status: object, text: object, url: str) -> tuple[int, str]:
    """Reject malformed transport payloads before they reach the cache or retry loop."""
    if not isinstance(status, int) or isinstance(status, bool) or not isinstance(text, str):
        raise AssetFetchError(f"Malformed NCAA response for {urlsplit(url).path}: expected integer status and text")
    return status, text


def _close_resource(resource: object) -> None:
    """Best effort, even while propagating a request error. Keep credentials out of logs."""
    try:
        closer = getattr(resource, "close", None)
        if callable(closer):
            closer()
    except Exception as exc:  # noqa: BLE001 - third-party teardown
        logger.debug("Could not close %s (%s)", type(resource).__name__, type(exc).__name__)


def _fetch_in_page(page: Any, url: str) -> "tuple[int, str]":
    try:
        result = page.evaluate(_RAW_FETCH_JS, url)
    except Exception as exc:  # only a dropped request is retried
        if not _browser_error(exc) or _DROPPED_FETCH not in str(exc):
            raise
        logger.debug("in-page fetch dropped, retrying once on the same browser")
        result = page.evaluate(_RAW_FETCH_JS, url)
    if not isinstance(result, dict):
        raise AssetFetchError(f"Malformed NCAA browser result for {urlsplit(url).path}")
    return _response(result.get("status"), result.get("text"), url)


def _raw_fetch(page: Any, url: str, nav_timeout_ms: int) -> "tuple[int, str]":
    """In-page ``fetch(url)`` for the browser transports.

    When stats.ncaa.org answers with its Terms gate (since 2026-09-22), accept it
    through the UI -- navigation redirects to /stats_terms; wait
    :data:`_TERMS_DWELL_MS`, tick the box, click Continue, which redirects back to
    *url*. Each acceptance covers 3 page views, spent server-side against the
    acceptance cookie (measured live 2026-09-25: a fresh session re-using the
    cookie is gated as well), and that redirect is one of the 3 -- so its body is
    returned instead of fetching the page again. A refused acceptance raises
    :class:`_TermsRefusedError`; a click-through that fails (proxy error, missing
    or unusable form) rotates like any transport error, and raises
    :class:`_TermsGateError` after :data:`_ACCEPT_FAILURES_MAX` of them in one fetch.
    """
    status, text = _fetch_in_page(page, url)
    if not _is_terms_gate(text):
        return status, text
    logger.info("stats.ncaa.org terms gate -- accepting (one %d ms dwell)", _TERMS_DWELL_MS)
    try:
        page.goto(url, wait_until="domcontentloaded", timeout=nav_timeout_ms)
        landed = None
        if _is_terms_gate(page.content()):
            if not all(page.locator(sel).count() for sel in ("#terms_accepted", "#stats-access-button")):
                raise _TermsAcceptError(
                    f"stats.ncaa.org terms acceptance failed: {url}: terms gate form changed or truncated"
                )
            page.wait_for_timeout(_TERMS_DWELL_MS)
            page.check("#terms_accepted")
            with page.expect_navigation(timeout=nav_timeout_ms) as nav:
                page.click("#stats-access-button")
            landed = nav.value
    except Exception as exc:
        if isinstance(exc, _TermsAcceptError) or not _retryable_transport_error(exc):
            raise
        raise _TermsAcceptError(f"stats.ncaa.org terms acceptance failed: {url}: {exc}") from exc
    if landed is not None and landed.url == url:
        status, text = _response(landed.status, landed.text(), url)
    else:
        status, text = _fetch_in_page(page, url)
    if _is_terms_gate(text):
        raise _TermsRefusedError(f"stats.ncaa.org terms gate not accepted: {url}")
    return status, text


class _PlaywrightTransport:
    """Stateful `FetchTransport` that drives an anti-detect Chromium (patchright)
    to clear the Akamai ``bm-verify`` challenge, then returns raw server HTML.

    **This is the suggested method for scraping stats.ncaa.org game-detail
    pages** (play-by-play / individual-stats / box-score), which sit behind an
    Akamai BotManager JS proof-of-work that ``curl_cffi`` cannot clear. Built
    via :func:`playwright_transport` and wired through
    :attr:`NcaaFetchConfig.transport` (or the :meth:`NcaaFetcher.with_browser`
    convenience). Re-proven live 2026-07-16 (10-game canary PASS).

    **Three tells must ALL be neutralized** (see the module docstring): (1)
    **new-headless** (``--headless=new``), not the old ``headless_shell``;
    (2) **patchright** patches ``navigator.webdriver`` + the ``Runtime.enable``
    CDP leak that get *vanilla* Playwright challenged; (3) a **real Chrome
    ``user_agent``** (new-headless leaks ``HeadlessChrome`` otherwise). Plus a
    **residential** proxy -- a datacenter IP gets an instant edge 403 no matter
    how clean the browser is.

    A real GPU is **not** required: a SwiftShader/virtio-GPU host clears
    bm-verify normally (342 bundles, zero failures, measured 2026-08-02). Software
    rendering costs throughput, not detection.

    Reuses ONE browser across the whole session: the first fetch navigates to
    mint the ``_abck`` cookie, every fetch (including the first) reads raw
    bytes via an in-page cookie-carrying ``fetch()``. Close it when done
    (context-manager, :meth:`close`, or the ``atexit`` safety net).
    """

    def __init__(
        self,
        *,
        headless_new: bool = True,
        challenge_wait_ms: int = 8000,
        nav_timeout_ms: int = 45000,
        user_agent: Optional[str] = None,
        solve_attempts: int = 3,
        relaunch_backoff: float = 2.0,
    ) -> None:
        self.headless_new = headless_new
        self.challenge_wait_ms = challenge_wait_ms
        self.nav_timeout_ms = nav_timeout_ms
        # Seconds to let a rotated-off context fully tear down before relaunching a
        # new one. A proxy rotation relaunches only the browser CONTEXT (not the
        # Playwright driver); rapid back-to-back relaunches with no settle crashed
        # patchright's driver (EPIPE) during a whole-season backfill. See _ensure_page.
        self.relaunch_backoff = max(0.0, relaunch_backoff)
        # How many times to (re-)run the bm-verify sensor before giving up and
        # letting the fetch layer rotate. The solve is PROVEN by the in-page
        # fetch, never assumed -- see __call__. Kept LOW on purpose: each
        # attempt costs a navigation + challenge_wait_ms, and when an IP simply
        # is not passing the sensor, rotating to a fresh proxy (fresh browser,
        # fresh sensor run) recovers far faster than re-waiting on the same one.
        self.solve_attempts = max(1, solve_attempts)
        # A REAL Chrome UA is load-bearing: new-headless otherwise reports
        # "HeadlessChrome" in navigator.userAgent, and that single tell is what made
        # every pre-2026-07-16 solve attempt fail. Overriding it (any real Chrome UA)
        # is half the fix; anti-detect patchright (webdriver=false) is the other half.
        self.user_agent = user_agent or (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36"
        )
        # Any (not object): these hold optional-import Playwright handles; the
        # module never imports playwright at type-check time.
        self._pw: Any = None
        self._browser: Any = None
        self._page: Any = None
        # Browser profile dir, tied to this transport's lifetime -- removed in
        # close() so a per-launch temp dir does not leak across proxy rotations.
        self._temp_dir: Any = None
        self._challenge_solved = False
        # The proxy this browser was LAUNCHED with. Playwright binds the proxy at
        # launch, so honoring a rotation means relaunching -- see _ensure_page.
        self._current_proxy: Optional[str] = None

    def _ensure_page(self, proxies: "dict[str, str]") -> None:
        proxy = proxies.get("http") or proxies.get("https") or None
        if self._page is not None:
            if proxy == self._current_proxy:
                return
            # The caller rotated the proxy. A live context is pinned to its LAUNCH
            # proxy, so reusing it would keep egressing from the old IP. Close only
            # the CONTEXT (keeping the Playwright driver alive), let it settle, then
            # relaunch on the new IP -- stop/starting the whole driver per rotation
            # crashed patchright (EPIPE) under a backfill's many rotations.
            logger.info("browser proxy rotated -> %s (relaunching context)", _redact_proxy_url(proxy))
            self._close_context()
            if self.relaunch_backoff:
                time.sleep(self.relaunch_backoff)
        if self._pw is None:  # start the Playwright DRIVER once; reuse across rotations
            try:
                from patchright.sync_api import sync_playwright
            except ImportError as exc:  # pragma: no cover - exercised only without patchright
                raise ImportError(
                    "The NCAA browser transport requires patchright -- an anti-detect "
                    "Playwright fork. Game-detail pages sit behind Akamai bm-verify, and "
                    "vanilla Playwright's navigator.webdriver=true is flagged (only "
                    "patchright, which patches that + the Runtime.enable CDP leak, clears "
                    "it). Install with: pip install patchright && patchright install "
                    "chromium. patchright is intentionally NOT a hard sportsdataverse "
                    "dependency."
                ) from exc
            import atexit

            self._pw = sync_playwright().start()
            atexit.register(self.close)
        import tempfile

        # launch_persistent_context (not launch + new_context) is the more stealthy
        # path patchright recommends. new-headless renders through the real GPU/ANGLE
        # (not the SwiftShader tell). The user_agent override is load-bearing (see
        # __init__). Proven live 2026-07-16: this exact shape clears bm-verify where
        # vanilla Playwright and a leaky-UA browser both failed.
        # Retain the profile dir on the instance so close() can remove it; a bare
        # mkdtemp leaked one dir per launch, and the browser relaunches on every
        # proxy rotation. TemporaryDirectory also GC-finalizes as a backstop.
        # Reap profiles stranded by killed runs, then mark ours so a later sweep
        # can tell it is live (see _sweep_orphan_profiles).
        _sweep_orphan_profiles(tempfile.gettempdir())
        self._temp_dir = tempfile.TemporaryDirectory(prefix=_PROFILE_PREFIX)
        Path(self._temp_dir.name, _OWNER_FILE).write_text(str(os.getpid()))
        _seed_shared_files(self._temp_dir.name)
        launch_kwargs: "dict[str, object]" = {
            "user_data_dir": self._temp_dir.name,
            "user_agent": self.user_agent,
            "no_viewport": True,
        }
        launch_kwargs.update(
            {"headless": False, "args": ["--headless=new"]} if self.headless_new else {"headless": True}
        )
        proxy = proxies.get("http") or proxies.get("https")
        if proxy:  # honor a configured RESIDENTIAL proxy; datacenter IPs get an edge 403
            parts = urlsplit(proxy)
            username = _fresh_session(parts.username)
            launch_kwargs["proxy"] = {
                "server": f"{parts.scheme}://{parts.hostname}:{parts.port}",
                **({"username": username} if username else {}),
                **({"password": parts.password} if parts.password else {}),
            }
        # launch_persistent_context returns a BrowserContext (closeable) -- kept in
        # self._browser so close() works unchanged.
        self._browser = self._pw.chromium.launch_persistent_context(**launch_kwargs)
        self._page = self._browser.pages[0] if self._browser.pages else self._browser.new_page()
        self._current_proxy = proxy

    def _close_context(self) -> None:
        """Close ONLY the browser context + its profile dir, keeping the Playwright
        DRIVER (``self._pw``) alive so a proxy rotation relaunches just the context.
        Repeatedly stop/starting the driver process is what crashed patchright
        (EPIPE) mid-backfill."""
        _close_resource(self._browser)
        if self._temp_dir is not None:
            _keep_shared_files(self._temp_dir.name)
            try:
                self._temp_dir.cleanup()
            except OSError:  # Chromium may still be writing into it
                # Our PID is alive, so the orphan sweep would never reclaim this dir;
                # remove what we can now rather than strand it for the process lifetime.
                shutil.rmtree(self._temp_dir.name, ignore_errors=True)
            self._temp_dir = None
        self._browser = self._page = None
        self._challenge_solved = False
        self._current_proxy = None

    def _solve_challenge(self, url: str) -> None:
        """Run a real navigation so the bm-verify sensor executes and mints ``_abck``.

        Gives the sensor up to :attr:`solve_attempts` cycles to clear the
        interstitial. Note this only observes the NAVIGATION; whether the token
        is actually usable is proven by the in-page fetch in :meth:`__call__`.
        """
        page = self._page
        page.goto(url, wait_until="domcontentloaded", timeout=self.nav_timeout_ms)
        for _ in range(self.solve_attempts):
            page.wait_for_timeout(self.challenge_wait_ms)
            if "bm-verify" not in page.content():
                break  # interstitial cleared

    def __call__(self, url: str, proxies: "dict[str, str]", headers: "dict[str, str]") -> "tuple[int, str]":
        self._ensure_page(proxies)
        status, text = 0, ""
        for attempt in range(1, self.solve_attempts + 1):
            if not self._challenge_solved:
                self._solve_challenge(url)
                self._challenge_solved = True
            try:
                status, text = _raw_fetch(self._page, url, self.nav_timeout_ms)
            except Exception:
                # The page may be left on an error page (chrome-error://); with a
                # single proxy the retry reuses it, so force a real navigation.
                self._challenge_solved = False
                raise
            if _is_session_denied(status, text):
                # Re-solving cannot lift a refused session. Drop the context so the next
                # fetch starts a fresh one even on the same proxy, and raise so the fetch
                # layer rotates.
                logger.info("Akamai denied this session (HTTP 403, %d-byte response) -- dropping it", len(text))
                self._close_context()
                if self.relaunch_backoff:  # same settle as a rotation relaunch (patchright EPIPE)
                    time.sleep(self.relaunch_backoff)
                raise _SessionDeniedError(f"Akamai denied this browser session (HTTP 403 Access Denied): {url}")
            if not _browser_response_unsolved(text) or _is_server_error(status, text):
                # A short 5xx page is the origin's answer, not a stub; re-solving cannot change it
                # (2026-11-26: a 643-byte HTTP 500 read as "bm-verify not passed" swept 200 proxies).
                return status, text
            # The solve did NOT take -- either it never passed, or Akamai
            # re-challenged once _abck aged out. The old code set
            # _challenge_solved=True after a BLIND wait and never checked, so a
            # failed solve latched "solved" and every later fetch returned an
            # unsolved response forever (1485 of them in one live run). The
            # fetch itself is the only honest proof; force a real re-solve.
            logger.info(
                "bm-verify not passed (%d-byte response) -- re-solving, attempt %d/%d",
                len(text),
                attempt,
                self.solve_attempts,
            )
            self._challenge_solved = False
        # Still unsolved after every attempt. Raise so the fetch layer's
        # rotate-on-transport-error path moves us to a fresh proxy -- which
        # relaunches the browser and runs a genuinely fresh sensor. Returning
        # the stub instead is what let the fetcher mistake it for a success.
        self._close_context()  # with one proxy in the pool, only this makes the retry a fresh session
        if self.relaunch_backoff:  # same settle as a rotation relaunch (patchright EPIPE)
            time.sleep(self.relaunch_backoff)
        raise RuntimeError(
            f"bm-verify not passed after {self.solve_attempts} attempts ({len(text)}-byte response): {url}"
        )

    def close(self) -> None:
        """Full teardown: close the context, stop the Playwright driver, remove the
        profile dir. Idempotent."""
        self._close_context()  # context + temp dir + solved/proxy state
        try:
            if self._pw is not None:
                self._pw.stop()
        except Exception as exc:  # noqa: BLE001 - best-effort teardown
            logger.debug("Could not close playwright (%s)", type(exc).__name__)
        self._pw = None

    def __enter__(self) -> "_PlaywrightTransport":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


def playwright_transport(
    *,
    headless_new: bool = True,
    challenge_wait_ms: int = 8000,
    nav_timeout_ms: int = 45000,
    user_agent: Optional[str] = None,
    solve_attempts: int = 3,
    relaunch_backoff: float = 2.0,
) -> "_PlaywrightTransport":
    """Build the **suggested** stats.ncaa.org game-detail scraping transport.

    Drives a real Chromium via Playwright in Chrome's new-headless mode
    (``--headless=new``) to clear the Akamai ``bm-verify`` challenge that
    ``curl_cffi`` cannot, then serves raw server HTML for the 5a-5e parsers.
    Playwright is a **lazy optional import** (not a hard dependency); a clear
    ``ImportError`` fires on first use if it is missing.

    Args:
        headless_new: Use ``--headless=new`` (real-GPU render, no window) --
            the default and the proven-working mode. ``False`` runs old
            headless (``headless_shell``), which Akamai flags -- avoid.
        challenge_wait_ms: Milliseconds to let the bm-verify sensor run after
            the first navigation.
        nav_timeout_ms: Per-navigation timeout.
        user_agent: Override the Chrome UA string.

    Returns:
        A stateful, callable ``FetchTransport`` reusing one browser for the
        session. Close it when done (it is a context manager, has ``close()``,
        and registers an ``atexit`` safety net).

    Example:
        Scrape a game end-to-end (the recommended path)::

            from sportsdataverse.mbb.mbb_ncaa_fetch import NcaaFetcher
            with NcaaFetcher.with_browser() as fetcher:
                pbp = fetcher.fetch_game_pbp("1613299")               # raw PBP HTML
                box = fetcher.fetch_game_individual_stats("1613299")  # raw box HTML
            # -> feed to get_box_lineup / create_lineup_data (mbb_ncaa_*_parser)
    """
    return _PlaywrightTransport(
        headless_new=headless_new,
        challenge_wait_ms=challenge_wait_ms,
        nav_timeout_ms=nav_timeout_ms,
        user_agent=user_agent,
        solve_attempts=solve_attempts,
        relaunch_backoff=relaunch_backoff,
    )


class NcaaFetcher:
    """Cache-first stats.ncaa.org fetcher, proxy-bound per the binding directive.

    Example:
        Scrape game-detail data (the **suggested** path -- browser transport
        clears the Akamai bm-verify wall; see :meth:`with_browser`)::

            from sportsdataverse.mbb.mbb_ncaa_fetch import NcaaFetcher
            with NcaaFetcher.with_browser() as fetcher:
                pbp = fetcher.fetch_game_pbp("1613299")               # raw PBP HTML
                box = fetcher.fetch_game_individual_stats("1613299")  # raw box HTML

        Un-challenged pages (landing / team) via the curl_cffi proxy path::

            from sportsdataverse.mbb.mbb_ncaa_fetch import NcaaFetcher, update_config
            update_config(proxy_url="http://user:pass@1.2.3.4:8080")
            fetcher = NcaaFetcher()
            html = fetcher.fetch_team_schedule("391")  # cached after this call

        Offline (injected transport + explicit pool, no network/env needed)::

            def fake(url, proxies, headers):
                return 200, "<html>...</html>"
            from sportsdataverse.mbb.mbb_ncaa_fetch import NcaaFetchConfig
            cfg = NcaaFetchConfig(cache_dir=tmp_path, transport=fake)
            fetcher = NcaaFetcher(cfg, proxy_pool=["http://u:p@1.1.1.1:1"])
    """

    def __init__(
        self,
        config: Optional[NcaaFetchConfig] = None,
        *,
        proxy_pool: Optional["list[str]"] = None,
    ) -> None:
        self.config = config or get_config()
        if proxy_pool is not None:
            self._pool: "list[str]" = list(proxy_pool)
        elif self.config.proxy_url:
            self._pool = [self.config.proxy_url]
        elif self.config.proxybonanza_key and self.config.proxybonanza_pkg:
            self._pool = load_proxybonanza_pool(self.config.proxybonanza_key, self.config.proxybonanza_pkg)
        else:
            self._pool = []
        self._proxy_idx = 0
        # Step size after an Akamai session denial (see _rotate). Its own instance so tests can seed it.
        self._rng = random.Random()
        # Proxies handed out during the current _get_with_rotation call; _pick_proxy prefers the others.
        self._tried: "set[str]" = set()
        # Successful fetches on the CURRENT proxy (drives config.rotate_every).
        self._since_rotate = 0
        # Proxies that returned a ban this session. stats.ncaa.org's per-IP bans
        # are permanent, so a burned proxy must never be handed out again --
        # otherwise rotation cycles straight back into a known-dead IP.
        self._dead: "set[str]" = set()
        # Proxies rotated away from, for any reason (denial, timeout, rotate_every). Not dead, but not
        # used again until every other live proxy has had its turn.
        self._used: set[str] = set()
        self._session: object = None  # lazy curl_cffi.Session (real transport only)

    @classmethod
    def with_browser(
        cls,
        config: Optional[NcaaFetchConfig] = None,
        *,
        proxy_pool: Optional["list[str]"] = None,
        **browser_opts: object,
    ) -> "NcaaFetcher":
        """Build a fetcher wired to the **suggested** browser transport.

        The go-to constructor for scraping game-detail pages
        (play-by-play / individual-stats / box-score): it attaches a
        :func:`playwright_transport` (Chrome new-headless, clears bm-verify)
        so those pages -- unreachable via the curl_cffi path -- become
        fetchable. No proxy pool required (the browser runs residential-direct;
        pass a *residential* ``proxy_pool`` if you need one -- datacenter IPs
        defeat bm-verify). Returns a context manager so the browser is closed
        on exit. ``browser_opts`` pass through to :func:`playwright_transport`
        (``headless_new=``, ``challenge_wait_ms=``, ...).
        """
        base = config or get_config()
        cfg = replace(base, transport=playwright_transport(**browser_opts))  # type: ignore[arg-type]
        return cls(cfg, proxy_pool=proxy_pool)

    def __enter__(self) -> "NcaaFetcher":
        return self

    def __exit__(self, *exc: object) -> None:
        """Release the browser transport or curl session without masking request failures."""
        _close_resource(self.config.transport)
        _close_resource(self._session)
        self._session = None

    def _default_transport(self, url: str, proxies: "dict[str, str]", headers: "dict[str, str]") -> "tuple[int, str]":
        try:
            import curl_cffi
        except ImportError as exc:  # pragma: no cover - exercised only on the live path
            raise ImportError(
                "Live stats.ncaa.org fetches require curl_cffi (the host "
                "TLS/JA3-blocks plain requests). Install with: pip install curl_cffi "
                "or pip install sportsdataverse[all]"
            ) from exc
        if self._session is None:
            session = curl_cffi.Session(impersonate=self.config.impersonate)
            session.headers.update({"Referer": NCAA_HOST_URL + "/", "Accept-Language": "en-US,en;q=0.9"})
            self._session = session
        from curl_cffi.requests import exceptions as curl_errors

        try:
            r = self._session.get(url, proxies=proxies, timeout=self.config.timeout)  # type: ignore[attr-defined]
        except (
            curl_errors.ConnectionError,
            curl_errors.Timeout,
            curl_errors.ProxyError,
            curl_errors.IncompleteRead,
        ) as exc:
            raise ConnectionError(f"NCAA transport interrupted for {urlsplit(url).path}") from exc
        return r.status_code, r.text

    def _get_with_rotation(self, url: str) -> str:
        transport = self.config.transport or self._default_transport
        headers = {"Referer": NCAA_HOST_URL + "/", "Accept-Language": "en-US,en;q=0.9"}
        # Empty pool is only reachable with a custom (browser / unblocker)
        # transport -- the default curl transport is guarded proxy-bound in
        # fetch_html. A sentinel "" => one attempt with no proxy (direct),
        # which the custom transport manages itself.
        pool = self._pool or [""]
        attempts = len(pool) + self.config.max_retries
        last_err = "no proxies in pool"
        repeats: dict[type[Exception], int] = {}
        self._tried.clear()
        for i in range(attempts):
            if i and self.config.rotation_backoff > 0:
                time.sleep(self.config.rotation_backoff)
            proxy = self._pick_proxy(pool)
            if proxy is None:
                raise AssetFetchError(
                    f"NCAA fetch failed: every proxy in the pool is banned "
                    f"({len(self._dead)}/{len(pool)}): {url}: {last_err}"
                )
            proxies = {"http": proxy, "https": proxy} if proxy else {}
            try:
                result = transport(url, proxies, headers)
                if not isinstance(result, tuple) or len(result) != 2:
                    raise AssetFetchError(f"Malformed NCAA transport result for {urlsplit(url).path}")
                status, text = _response(*result, url)
                if _is_server_error(status, text):
                    raise _ServerErrorAnswer(f"stats.ncaa.org answered HTTP {status}: {url}")
            except Exception as exc:
                if not _retryable_transport_error(exc):
                    # Preserve the original exception and traceback for parser and setup defects.
                    if hasattr(exc, "add_note"):
                        exc.add_note(f"NCAA request: {urlsplit(url).path}")
                    raise
                last_err = str(exc)
                # Which error rotated (and relaunched the browser) is otherwise
                # invisible until the pool is exhausted. Keep only a leading browser error code.
                logger.debug(
                    "transport error on %s: %s: %s",
                    _redact_proxy_url(proxy),
                    type(exc).__name__,
                    code.group() if (code := _NETWORK_CODE.match(str(exc))) else "no network code",
                )
                if (stop := self._after_transport_error(exc, repeats)) is not None:
                    raise stop from exc
                continue
            if _is_terms_gate(text):
                # Only a browser transport can try the Terms gate (_raw_fetch).
                # From any other transport the form is neither content nor a ban,
                # and no proxy rotation gets past it.
                raise _TermsGateError(f"stats.ncaa.org terms gate needs the browser transport: {url}")
            if status == 200 and _is_challenge(text):
                # Third response class: a 200 with no ban marker that is still an
                # unsolved bm-verify shell. The browser transport already tried a
                # re-solve, so this IP is not currently clearing the sensor. NOT a
                # ban -- the IP may be perfectly healthy -- so rotate to a fresh
                # proxy (which relaunches the browser = a fresh solve) but do NOT
                # retire it. Returning this shell is what made the fetcher believe
                # it had succeeded and hammer one IP into a permanent ban.
                last_err = "bm-verify challenge not cleared"
                self._rotate("challenge not cleared")
                continue
            if status == 200 and (answer := _answer_error(url, text)) is not None:  # an answer: no rotation
                self._count_fetch()
                raise answer
            if status == 404 and _ban_check(text) == "clean" and not _is_challenge(text):
                # A real "no such page": the host answered, and no other proxy
                # answers differently -- rotating the whole pool on it reads as a ban.
                raise NoDataError(f"stats.ncaa.org has no page at {url} (HTTP 404)")
            if status in (400, 422) and _ban_check(text) == "clean" and not _is_challenge(text):
                # The request itself is wrong (repo-wide rule): no proxy answers it differently.
                raise ValueError(f"stats.ncaa.org rejected {url}: HTTP {status}; not retried")
            if status == 200 and _ban_check(text) == "clean":
                self._count_fetch()
                return text
            marker = _ban_check(text)
            last_err = f"status={status} {marker}"
            if proxy and (status == 403 or marker != "clean"):
                last_err = f"ban suspected: {last_err}"
                self._after_ban(proxy, pool, last_err)
            self._rotate("ban/failed response")
        raise AssetFetchError(
            f"NCAA fetch failed after rotating proxies (pool exhausted, {attempts} attempts): {url}: {last_err}"
        )

    def _after_ban(self, proxy: str, pool: list[str], why: str) -> None:
        """Make sure a banned exit IP is never asked again: a new session id is a new IP; a fixed one is retired."""
        username = urlsplit(proxy).username or ""
        if "-session-" in username:
            # Changing the entry itself also makes a browser relaunch when it is the only one in the pool.
            pool[self._proxy_idx % len(pool)] = proxy.replace(username, _fresh_session(username) or "", 1)
            logger.warning("proxy %s looks banned (%s) -- new exit IP next", _redact_proxy_url(proxy), why)
            return
        self._dead.add(proxy)
        logger.warning(
            "proxy %s looks banned (%s) -- retiring it for this session (%d/%d dead)",
            _redact_proxy_url(proxy),
            why,
            len(self._dead),
            len(pool),
        )

    def _after_transport_error(self, exc: Exception, repeats: dict[type[Exception], int]) -> AssetFetchError | None:
        """Rotate after a transport error, or return the error to raise once a :data:`_STOP_AFTER`
        failure has happened on enough proxies in this fetch (*repeats*) to be the page's."""
        if type(exc) in _STOP_AFTER:
            limit, error = _STOP_AFTER[type(exc)]
            repeats[type(exc)] = n = repeats.get(type(exc), 0) + 1
            if n >= limit:
                return error(f"{exc} (on {n} proxies)")
        self._rotate("transport error", jump=isinstance(exc, _SessionDeniedError))
        return None

    def _count_fetch(self) -> None:
        """Count one answered request on this proxy; rotate once it reaches ``rotate_every``."""
        self._since_rotate += 1
        if self.config.rotate_every and self._since_rotate >= self.config.rotate_every:
            # Proactive: retire this IP while it is still HEALTHY. Waiting
            # for a ban means the ban already happened -- and it's permanent.
            self._rotate(f"{self._since_rotate} fetches on this proxy")

    def _rotate(self, why: str, *, jump: bool = False) -> None:
        """Advance to the next proxy and reset the per-proxy fetch counter.

        ``jump=True`` (an Akamai session denial) moves a random distance round the pool instead of one step.
        A sticky residential port keeps its exit IP for minutes, and sharded runs give every shard the same
        ring at an offset. Shards that keep getting denied step +1 while healthy ones stand still, so they
        catch each other up and then move together. Each follower then lands on the IP the leader was just
        denied on. Baseball 2013 on 2026-11-24 (8 shards, 50 ports) went from 0.7 to 14 denials per saved
        contest that way. A random step breaks the bunch.

        Whatever the reason, the proxy is remembered across fetches (see :meth:`_pick_proxy`): with only denials
        remembered, one dead port is soon the only proxy left "unused", and nearly every page starts on it.
        """
        n = len(self._pool)
        if n:
            self._used.add(self._pool[self._proxy_idx % n])
        self._proxy_idx += self._rng.randrange(1, n) if jump and n > 2 else 1
        self._since_rotate = 0
        logger.debug("rotating proxy: %s%s", why, " (session denied: random jump)" if jump else "")

    def _pick_proxy(self, pool: "list[str]") -> Optional[str]:
        """Next non-dead proxy in ring order, or ``None`` when every proxy is burned.

        Within one fetch, a proxy not tried yet comes first, so a mix of denial jumps and +1 steps cannot use
        up the attempts while a live proxy goes untried. Once all are tried, any live proxy will do. A proxy
        rotated away from in an earlier fetch is passed over until every live one has had its turn.
        The ``[""]`` sentinel (custom transport, no pool) is never marked dead.
        """
        if self._used.issuperset(set(pool) - self._dead):
            self._used.clear()
        for skip in (self._tried | self._dead | self._used, self._tried | self._dead, self._dead):
            for k in range(len(pool)):
                proxy = pool[(self._proxy_idx + k) % len(pool)]
                if proxy not in skip:
                    self._proxy_idx += k
                    self._tried.add(proxy)
                    return proxy
        return None

    def fetch_html(self, path: str, *, force: bool = False) -> str:
        """Fetch *path* (bare path or full stats.ncaa.org URL), cache-first.

        Args:
            path: e.g. ``"contests/4690813/play_by_play"`` or a full ``https://stats.ncaa.org/...`` URL.
            force: Bypass the cache and re-fetch, overwriting the cache file.

        Returns:
            The response HTML, decoded as UTF-8.

        Raises:
            ValueError: *path* is a full URL for a host other than
                ``stats.ncaa.org``, or stats.ncaa.org answered HTTP 400 / 422
                with no ban or challenge page (one request, no rotation).
            RuntimeError: No proxy is configured (the binding directive --
                there is no direct-fetch mode).
            NoDataError: stats.ncaa.org answered HTTP 404 (one request, no rotation).
            AssetFetchError: The fetch failed and the answer is unknown: every
                proxy in the pool looked banned, the pool was exhausted on
                transport errors or bm-verify challenges that did not clear, or
                the Terms gate could not be passed.
            ImportError: An optional dependency the selected transport needs is not installed -- patchright
                for the browser transport. Raised immediately rather than rotated on: no amount of proxy
                rotation installs a package, and reporting it as a pool exhaustion reads as a ban. Carries the
                install instruction.
        """
        cache_file = cached_path(path, cache_dir=self.config.cache_dir)
        if cache_file.exists() and not force:
            text = cache_file.read_text(encoding="utf-8")
            if _cached_page_usable(text):  # a cached shell / stub / Terms gate is a miss
                return text
            logger.info("cached %s is not a usable page (%d bytes) -- re-fetching", cache_file.name, len(text))
        if self.config.transport is None and not self._pool:
            raise RuntimeError(
                "NcaaFetcher has no proxy configured. The default curl_cffi transport "
                "must route through a proxy (set NcaaFetchConfig.proxy_url, or "
                "proxybonanza_key + proxybonanza_pkg / SDV_PY_NCAA_PROXY_URL / "
                "SDV_PY_PROXYBONANZA_KEY+_PKG) -- there is no direct-fetch mode. "
                "For game-detail scraping use the browser transport "
                "(NcaaFetcher.with_browser() / transport=playwright_transport()), "
                "which manages its own network and needs no proxy pool."
            )
        url = f"{NCAA_HOST_URL}/{_normalize_path(path)}"
        retries, backoff = max(0, self.config.terms_retries), max(0.0, self.config.terms_backoff)
        for attempt in range(retries + 1):
            try:
                text = self._get_with_rotation(url)
                break
            except _TermsRefusedError as exc:
                if attempt == retries:
                    raise
                logger.warning("%s -- backing off %.0f s (%d/%d)", exc, backoff, attempt + 1, retries)
                time.sleep(backoff)
        cache_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = cache_file.with_name(f"{cache_file.name}.{os.getpid()}.tmp")  # processes may share the folder
        tmp.write_text(text, encoding="utf-8")
        os.replace(tmp, cache_file)  # atomic: a killed write must not leave a torn page the cache accepts
        return text

    def fetch_game_pbp(self, contest_id: object, *, legacy: bool = False, force: bool = False) -> str:
        """Fetch a game's play-by-play page."""
        path = f"game/play_by_play/{contest_id}" if legacy else f"contests/{contest_id}/play_by_play"
        return self.fetch_html(path, force=force)

    def fetch_game_box(self, contest_id: object, period: int = 1, *, legacy: bool = False, force: bool = False) -> str:
        """Fetch a game's box-score *landing* page for *period* (1-indexed).

        Note: on current (2026) stats.ncaa.org this page is the team-stats /
        game-leaders view -- the per-player box the box-score parser consumes
        split out into :meth:`fetch_game_individual_stats`. Kept for the
        team-stats surface and the legacy layout.
        """
        if legacy:
            path = f"game/box_score/{contest_id}?period_no={period}"
        else:
            path = f"contests/{contest_id}/box_score?period_no={period}"
        return self.fetch_html(path, force=force)

    def fetch_game_individual_stats(self, contest_id: object, *, legacy: bool = False, force: bool = False) -> str:
        """Fetch a game's per-player box (the ``individual_stats`` tab).

        This is the page :func:`~sportsdataverse.mbb.mbb_ncaa_boxscore_parser
        .get_box_lineup` parses on current markup (``format_version=1``): two
        ``table.dataTable.small_font#competitor_*`` per-team player tables.
        The server ignores ``?period_no`` here (returns the full-game box), so
        there is no period argument.

        The modern box split out of ``box_score`` into this tab; the
        legacy (pre-2018) layout has no separate individual-stats page, so
        ``legacy=True`` falls back to the legacy ``box_score`` path.
        """
        path = f"game/box_score/{contest_id}" if legacy else f"contests/{contest_id}/individual_stats"
        return self.fetch_html(path, force=force)

    def fetch_team_roster(self, team_id: object, year_id: object, *, legacy: bool = False, force: bool = False) -> str:
        """Fetch a team's roster page for *year_id*.

        The URL shape follows the confirmed team-id scheme by analogy; it has
        not been confirmed live on its own (see the module docstring).
        """
        path = f"team/{team_id}/{year_id}/roster" if legacy else f"teams/{team_id}/roster/{year_id}"
        return self.fetch_html(path, force=force)

    def fetch_team_schedule(self, team_id: object, *, legacy: bool = False, force: bool = False) -> str:
        """Fetch a team's game-by-game schedule page.

        The modern shape (``teams/{id}/game_by_game``) is confirmed live; the
        legacy shape is by analogy
        (see :meth:`fetch_team_roster`'s note).
        """
        path = f"team/{team_id}" if legacy else f"teams/{team_id}/game_by_game"
        return self.fetch_html(path, force=force)


__all__ = [
    "NCAA_HOST",
    "NCAA_HOST_URL",
    "NcaaFetchConfig",
    "NcaaFetcher",
    "get_config",
    "update_config",
    "reset_config",
    "load_proxybonanza_pool",
    "playwright_transport",
    "cached_path",
    "is_cached",
]
