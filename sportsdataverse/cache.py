"""sportsdataverse.cache — tiered TTL response cache.

The package-wide HTTP layer (:func:`sportsdataverse.dl_utils.download`)
optionally checks this cache before hitting the network. Cached
responses are keyed by ``(url, params)`` and tagged with the wall-clock
time they were stored; reads return the cached body when it's still
within its TTL.

Three modes
~~~~~~~~~~~

* ``"off"`` (default) — no caching, every call hits the network.
  Behavior is identical to pre-0.0.51.
* ``"memory"`` — in-process dict. Lost on interpreter restart.
* ``"filesystem"`` — JSON files under
  ``~/.cache/sportsdataverse/`` (or ``$SDV_PY_CACHE_DIR`` if set).
  Survives across notebook sessions.

Switch modes via :func:`set_cache_mode`::

    import sportsdataverse as sdv
    sdv.set_cache_mode("filesystem")            # persist to disk
    sdv.set_cache_mode("memory")                # in-process only
    sdv.set_cache_mode("off")                   # disable entirely

Tiered TTL
~~~~~~~~~~

Different endpoints have wildly different staleness tolerances. The
:func:`pick_ttl` helper inspects the URL and assigns one of six tiers:

============  =========================  =====================================
Tier          TTL                        Endpoints
============  =========================  =====================================
IMMUTABLE     30 days                    PBP / boxscore / summary for past
                                         games, NHL Records, glossaries
REFERENCE     7 days                     venues, franchises, league meta,
                                         divisions, seasons, draft picks
SLOW          24 hours                   team rosters, athlete profiles,
                                         season-summary standings
MODERATE      1 hour (default)           leaders, season-to-date stats,
                                         current standings
FAST          5 minutes                  news, injuries
LIVE          0 (no cache)               ``/scoreboard/now``,
                                         in-progress PBP, live boxscore
============  =========================  =====================================

Override per call via ``cache_ttl=`` kwarg on
:func:`sportsdataverse.dl_utils.download`, or globally via
:func:`set_default_ttl`. Use zero seconds to bypass caching. Enabled caches
reject boolean durations with ``TypeError``.

Invalidation
~~~~~~~~~~~~

::

    sdv.clear_cache()                       # everything
    sdv.clear_cache(pattern="*roster*")     # filename-glob subset
    sdv.clear_cache(url="https://...")      # one exact URL+params combo
"""

from __future__ import annotations

import copy
import fnmatch
import hashlib
import json
import os
import re
import time
import warnings
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile as _NamedTemporaryFile
from typing import Any

from requests import Request
from requests.structures import CaseInsensitiveDict

# ---------------------------------------------------------------------------
# TTL tiers
# ---------------------------------------------------------------------------

IMMUTABLE = timedelta(days=30)
REFERENCE = timedelta(days=7)
SLOW = timedelta(hours=24)
MODERATE = timedelta(hours=1)
FAST = timedelta(minutes=5)
LIVE = timedelta(seconds=0)  # 0 = don't cache

#: Default TTL when the URL doesn't match any tiered pattern.
DEFAULT_TTL = MODERATE


# Compiled patterns for URL → tier classification. Patterns are tried
# in order; first match wins.
_TIER_RULES = [
    # LIVE — never cache anything that's actively updating
    (re.compile(r"/scoreboard/(?:[^/?#]+/)?now\b"), LIVE),  # NHL serves /scoreboard/{team}/now too (B-M11)
    (re.compile(r"/score/now\b"), LIVE),
    (re.compile(r"/standings/now\b"), LIVE),
    (re.compile(r"/playerstatusupdate\b"), LIVE),
    # IMMUTABLE — completed games never change
    (re.compile(r"/gamecenter/\d+/(play-by-play|boxscore|landing|right-rail)"), IMMUTABLE),
    (re.compile(r"/scoreboard\b[^#]*[?&]dates=(\d{8})(?:-(\d{8}))?(?:[&#]|$)"), None),  # special-cased below
    (re.compile(r"/glossary\b"), IMMUTABLE),
    (re.compile(r"/award\b"), IMMUTABLE),
    (re.compile(r"records\.nhl\.com/site/api/(player|coach|draft|attendance|franchise)"), IMMUTABLE),
    # FAST — frequent churn (must come before REFERENCE's broad /sports/ match)
    (re.compile(r"/news\b"), FAST),
    (re.compile(r"/injuries\b"), FAST),
    # SLOW — change with trades / call-ups / weekly games
    (re.compile(r"/teams/\d+/(schedule|roster)\b"), SLOW),
    (re.compile(r"/roster\b"), SLOW),
    (re.compile(r"/(player|athlete)/\d+/landing"), SLOW),
    # REFERENCE — change a few times a year
    (re.compile(r"/draft/picks/\d{4}"), REFERENCE),
    (re.compile(r"/(venues?|franchises?|divisions?|seasons?)\b"), REFERENCE),
    # Catchalls: stats / leaders / standings → MODERATE (default)
]


def pick_ttl(url: str, today: datetime | None = None) -> timedelta:
    """Inspect a URL and return the appropriate cache TTL.

    Args:
        url: The full request URL.
        today: For testability — override "now" so date-comparison logic
            ( e.g. is this scoreboard for a past date? ) is deterministic.

    Returns:
        ``timedelta(0)`` means "do not cache" (LIVE tier). Otherwise the
        cached body is considered fresh until ``saved_at + ttl`` is
        reached.

    Examples::

        pick_ttl("https://api-web.nhle.com/v1/scoreboard/now")
        timedelta(seconds=0)                              # LIVE

        pick_ttl("https://api-web.nhle.com/v1/gamecenter/2023030417/play-by-play")
        timedelta(days=30)                                # IMMUTABLE

        pick_ttl("https://site.api.espn.com/.../news?limit=5")
        timedelta(seconds=300)                            # FAST
    """
    today = today or datetime.now(timezone.utc)
    today_yyyymmdd = today.strftime("%Y%m%d")

    for pattern, tier in _TIER_RULES:
        m = pattern.search(url)
        if not m:
            continue
        if tier is None:
            # ESPN accepts a single day or YYYYMMDD-YYYYMMDD range. Only
            # ranges entirely in the past are immutable; today/future are LIVE.
            date_match = max(m.group(1), m.group(2) or m.group(1))
            try:
                if int(date_match) < int(today_yyyymmdd):
                    return IMMUTABLE
            except (ValueError, IndexError):
                pass
            return LIVE
        return tier
    return DEFAULT_TTL


# ---------------------------------------------------------------------------
# Mode + key helpers
# ---------------------------------------------------------------------------

_VALID_MODES = ("off", "memory", "filesystem")
_MODE: str = "off"
_MEMORY_CACHE: dict[str, dict[str, Any]] = {}
_DEFAULT_TTL_OVERRIDE: timedelta | None = None


def set_cache_mode(mode: str) -> None:
    """Switch the global cache mode.

    Args:
        mode: One of ``"off"``, ``"memory"``, ``"filesystem"``.

    Raises:
        ValueError: If ``mode`` is not one of the three valid options.
    """
    global _MODE
    if mode not in _VALID_MODES:
        raise ValueError(
            f"Invalid cache mode {mode!r}. Choose one of {list(_VALID_MODES)}.",
        )
    _MODE = mode


def get_cache_mode() -> str:
    """Return the current cache mode.

    Returns:
        str: ``"off"``, ``"memory"`` or ``"filesystem"``.
    """
    return _MODE


def _as_duration(override: timedelta | float) -> timedelta:
    if isinstance(override, timedelta):
        return override
    if isinstance(override, (int, float)) and not isinstance(override, bool):
        return timedelta(seconds=override)
    raise TypeError(f"ttl must be timedelta or seconds, got {type(override)}")


def set_default_ttl(ttl: timedelta | float | None) -> None:
    """Override the default TTL for endpoints not matched by the tier rules.

    Args:
        ttl: A ``timedelta``, a duration in seconds (excluding booleans), or
            ``None`` to reset to the built-in :data:`DEFAULT_TTL`
            (``MODERATE`` = 1 hour).
    """
    global _DEFAULT_TTL_OVERRIDE
    _DEFAULT_TTL_OVERRIDE = None if ttl is None else _as_duration(ttl)


def _resolve_ttl(
    url: str,
    override: timedelta | float | None = None,
    *,
    params: dict[str, Any] | None = None,
) -> timedelta:
    """Apply override → default-override → tier-rule fallback chain.

    ``override`` is a ``timedelta`` or seconds: the runtimes spell "never cache" as
    ``cache_ttl=0``, which reached ``.total_seconds()`` on an ``int`` and raised whenever a
    cache mode was on.
    """
    if override is not None:
        return _as_duration(override)
    if params:
        # Classify the same query that requests sends, including dates supplied
        # separately by the scoreboard wrappers. Cache keys remain unchanged.
        url = Request("GET", url, params=params).prepare().url or url
    ttl = pick_ttl(url)
    # Only apply default-override when the URL fell through to DEFAULT_TTL
    if ttl == DEFAULT_TTL and _DEFAULT_TTL_OVERRIDE is not None:
        return _DEFAULT_TTL_OVERRIDE
    return ttl


#: Stem of every filesystem entry (:func:`_cache_key`); ``clear_cache`` deletes nothing else.
_ENTRY_STEM = re.compile(r"[0-9a-f]{32}")
#: How every entry :func:`cache_set` writes begins (``saved_at`` is the first key it dumps).
_ENTRY_HEAD = b'{"saved_at":'


def _is_entry(path: Path) -> bool:
    """A file this cache wrote: a key-named ``.json`` that opens like a cache entry.

    The content check keeps a user's own md5-named JSON in a shared ``SDV_PY_CACHE_DIR``.
    """
    if not _ENTRY_STEM.fullmatch(path.stem):
        return False
    try:
        with path.open("rb") as fh:
            return fh.read(len(_ENTRY_HEAD)) == _ENTRY_HEAD
    except OSError:
        return False


def _cache_dir() -> Path:
    """Resolve the filesystem cache directory.

    Honors ``$SDV_PY_CACHE_DIR`` for users who want to put the cache
    on a fast SSD / tmpfs / project-local directory. Defaults to
    ``~/.cache/sportsdataverse/``.
    """
    override = os.environ.get("SDV_PY_CACHE_DIR")
    if override:
        return Path(override).expanduser()
    return Path.home() / ".cache" / "sportsdataverse"


def _cache_key(url: str, params: dict[str, Any] | None = None) -> str:
    """Stable filename-safe hash of (url, sorted-params)."""
    payload = url
    if params:
        # Sort to make the key order-insensitive
        items = sorted(params.items())
        payload += "?" + "&".join(f"{k}={v}" for k, v in items if v is not None)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:32]


# ---------------------------------------------------------------------------
# Cached-response shim — quacks like requests.Response
# ---------------------------------------------------------------------------


class CachedResponse:
    """Minimal ``requests.Response``-shaped object served from the cache.

    Implements the four attributes/methods every sportsdataverse wrapper
    touches: ``.json()``, ``.status_code``, ``.text``, ``.url``. The
    cache stores parsed-JSON bodies (not raw bytes), so ``.json()`` is a
    no-op return and ``.text`` is a re-serialization.
    """

    def __init__(
        self,
        body: Any,
        url: str = "",
        status_code: int = 200,
        from_cache: bool = True,
    ) -> None:
        self._body = body
        self.url = url
        self.status_code = status_code
        self.from_cache = from_cache
        # The cache only stores bodies that decoded as JSON (``dl_utils.download``), and ``.text``
        # re-serializes JSON, so a hit IS JSON: say so, or a getter that branches on the
        # Content-Type (statcast, torvik, the basketball runtimes) reads it as text (B-M10, B-GB-04).
        # ponytail: a JSON body a host labeled text/plain comes back labeled JSON; store the
        # original content type with the entry if a getter ever needs that distinction.
        self.headers = CaseInsensitiveDict({"X-From-Cache": "1", "Content-Type": "application/json"})

    def json(self) -> Any:
        return self._body

    @property
    def text(self) -> str:
        return json.dumps(self._body)

    @property
    def content(self) -> bytes:
        return self.text.encode("utf-8")

    def __repr__(self) -> str:
        return f"<CachedResponse [{self.status_code}] from-cache={self.from_cache}>"


# ---------------------------------------------------------------------------
# Read / write
# ---------------------------------------------------------------------------


def cache_get(
    url: str,
    params: dict[str, Any] | None = None,
    *,
    ttl: timedelta | float | None = None,
) -> dict[str, Any] | None:
    """Fetch a cached body. Returns ``None`` on miss / expiry / mode=off."""
    if _MODE == "off":
        return None
    effective_ttl = _resolve_ttl(url, ttl, params=params)
    if effective_ttl.total_seconds() <= 0:
        return None  # LIVE — never serve from cache

    key = _cache_key(url, params)
    if _MODE == "memory":
        entry = _MEMORY_CACHE.get(key)
    else:  # filesystem
        path = _cache_dir() / f"{key}.json"
        if not path.exists():
            return None
        try:
            entry = json.loads(path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            return None

    if not entry:
        return None
    saved_str = entry.get("saved_at")
    if not saved_str:
        return None
    try:
        saved = datetime.fromisoformat(saved_str)
    except ValueError:
        return None
    age = datetime.now(timezone.utc) - saved
    if age > effective_ttl:
        return None
    # A memory hit is the stored object: copy it, or one caller's edit reaches every later hit.
    return copy.deepcopy(entry.get("body")) if _MODE == "memory" else entry.get("body")


def _scrub_body(node: Any, secrets: list[str]) -> Any:
    """Copy of ``node`` with the request's own credentials removed (the live response is untouched).

    Every string leaf has each collected credential value (:func:`_request_secrets`) replaced
    exactly. Nothing is pattern-matched: a signed media URL in the body (``Signature=``,
    ``X-Amz-Signature=``) is data the caller needs, and a pattern pass came back ``REDACTED`` on a
    cache hit (R897-4). Dict keys and non-string leaves are never rewritten, so a cache hit equals
    a live call for any body that does not carry the request's own credential.
    """
    if isinstance(node, str):
        for sec in secrets:
            node = node.replace(sec, "REDACTED")
        return node
    if isinstance(node, dict):
        return {k: _scrub_body(v, secrets) for k, v in node.items()}
    if isinstance(node, list):
        return [_scrub_body(v, secrets) for v in node]
    return node


def _request_secrets(url: str, params: dict[str, Any] | None = None) -> list[str]:
    """The credential values a request carried: URL query pairs, key-as-path-segment, and
    ``params`` entries whose NAME ends in a credential name (``apiKey``, ``api_token``,
    ``user_key``, ...)."""
    from sportsdataverse.errors import _PATH_KEY, _SECRET_PAIR

    found = [m.group(3).rstrip(",;)]}") for m in _SECRET_PAIR.finditer(url)]
    found += [m.group(0)[len(m.group(1)) :] for m in _PATH_KEY.finditer(url)]
    for k, v in (params or {}).items():
        if not isinstance(v, (str, int)) or isinstance(v, bool):
            continue
        # The name matches when a credential name ends exactly where ``k`` does (``api_token``,
        # ``user_key``); a fullmatch missed every prefixed name (R897-5).
        probe = f"?{k}=x"
        m = _SECRET_PAIR.search(probe)
        if m is not None and m.end() == len(probe):
            found.append(str(v))
    return [v for v in dict.fromkeys(found) if len(v) >= 8]  # a short value would shred ordinary text


def _publish_cache_entry(staging: Path, path: Path) -> None:
    """Allow a concurrent Windows reader or writer a brief chance to release the entry."""
    try:
        os.replace(staging, path)
    except PermissionError as exc:
        if getattr(exc, "winerror", None) not in (5, 32):  # access denied or sharing violation
            raise
        time.sleep(0.01)
        os.replace(staging, path)


def _write_cache_entry(path: Path, payload: str) -> None:
    """Publish only a complete response, leaving any previous entry intact on interruption."""
    # Each writer owns a distinct temporary file in the destination directory.
    # Close before replacing on Windows. The .tmp suffix keeps it out of cache reads and clears.
    staging: Path | None = None
    try:
        with _NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, suffix=".tmp", delete=False) as stream:
            staging = Path(stream.name)
            stream.write(payload)
        _publish_cache_entry(staging, path)
        staging = None
    finally:
        if staging is not None:
            staging.unlink(missing_ok=True)


def cache_set(
    url: str,
    params: dict[str, Any] | None,
    body: Any,
    *,
    ttl: timedelta | float | None = None,
) -> None:
    """Persist a body to the cache. No-op when mode=off or TTL=LIVE."""
    if _MODE == "off":
        return
    effective_ttl = _resolve_ttl(url, ttl, params=params)
    if effective_ttl.total_seconds() <= 0:
        return

    key = _cache_key(url, params)  # keyed on the real URL so read-through still hits
    # Scrub BEFORE storing: the entry sits in memory or on disk and carries the request URL
    # (API key and all) plus whatever the server echoed back.
    from sportsdataverse.errors import _redact_secrets

    entry = {
        "saved_at": datetime.now(timezone.utc).isoformat(),
        "url": _redact_secrets(url),
        "body": _scrub_body(body, _request_secrets(url, params)),
    }
    if _MODE == "memory":
        _MEMORY_CACHE[key] = entry
    else:  # filesystem
        cache_dir = _cache_dir()
        try:
            cache_dir.mkdir(parents=True, exist_ok=True)
            path = cache_dir / f"{key}.json"
            _write_cache_entry(path, json.dumps(entry, ensure_ascii=False))
        except OSError:
            # Disk full / permission denied — fail silently so a cache
            # write never breaks the calling wrapper.
            pass


def clear_cache(
    *,
    url: str | None = None,
    params: dict[str, Any] | None = None,
    pattern: str | None = None,
) -> int:
    """Invalidate cached entries.

    Args:
        url: If given, clear only the entry for this exact (url, params)
            combo.
        params: Companion to ``url=``.
        pattern: Filename glob (e.g. ``"*"``, ``"a*"``, ``"abc??"``) tested
            against the cache key. Use ``"*"`` to nuke everything; this
            is what the bare ``clear_cache()`` does internally.

    Returns:
        Number of entries removed.
    """
    if url is not None:
        key = _cache_key(url, params)
        return _drop_one(key)

    glob = pattern or "*"
    return _drop_matching(glob)


def _remove(path: Path) -> bool:
    """Delete one cache file; ``False`` when it is already gone or locked (a Windows handle), never a raise.

    A locked entry warns: the caller asked for it to be gone, and it is still served.
    """
    try:
        path.unlink()
    except FileNotFoundError:
        return False
    except PermissionError:
        warnings.warn(
            f"clear_cache: {path} is in use by another process and was not deleted; it stays cached",
            RuntimeWarning,
            stacklevel=4,  # _remove <- _drop_one/_drop_matching <- clear_cache <- the caller
        )
        return False
    return True


def _drop_one(key: str) -> int:
    if _MODE == "memory":
        if key in _MEMORY_CACHE:
            del _MEMORY_CACHE[key]
            return 1
        return 0
    if _MODE == "filesystem":
        return int(_remove(_cache_dir() / f"{key}.json"))
    return 0


def _drop_matching(glob: str) -> int:
    if _MODE == "memory":
        keys = [k for k in _MEMORY_CACHE if fnmatch.fnmatch(k, glob)]
        for k in keys:
            del _MEMORY_CACHE[k]
        return len(keys)
    if _MODE == "filesystem":
        cache_dir = _cache_dir()
        if not cache_dir.exists():
            return 0
        # Only the files this cache wrote (``<32-hex key>.json``): ``cache_dir`` defaults to
        # ~/.cache/sportsdataverse, which also holds the NFL cache and its downloaded models,
        # and an SDV_PY_CACHE_DIR may hold anything. Never rmtree it.
        count = 0
        for path in cache_dir.glob("*.json"):
            if _is_entry(path) and fnmatch.fnmatch(path.stem, glob):
                count += _remove(path)  # a locked entry is skipped, not counted
        return count
    return 0


def cache_stats() -> dict[str, Any]:
    """Return a snapshot of the cache for debugging / inspection.

    Cheap — doesn't read the cached bodies, just counts + sizes.

    Returns:
        dict[str, Any]: ``mode`` (the current cache mode), ``entries`` (cached responses: memory
            entries, or cache files in filesystem mode) and ``disk_bytes`` (total size of those files;
            0 unless the mode is ``"filesystem"``).
    """
    out: dict[str, Any] = {"mode": _MODE, "entries": 0, "disk_bytes": 0}
    if _MODE == "memory":
        out["entries"] = len(_MEMORY_CACHE)
    elif _MODE == "filesystem":
        cache_dir = _cache_dir()
        if cache_dir.exists():
            files = list(cache_dir.glob("*.json"))
            out["entries"] = len(files)
            out["disk_bytes"] = sum(f.stat().st_size for f in files)
            out["cache_dir"] = str(cache_dir)
    return out


__all__ = [
    # Mode control
    "set_cache_mode",
    "get_cache_mode",
    "set_default_ttl",
    # TTL tiers
    "IMMUTABLE",
    "REFERENCE",
    "SLOW",
    "MODERATE",
    "FAST",
    "LIVE",
    "DEFAULT_TTL",
    "pick_ttl",
    # Read/write
    "cache_get",
    "cache_set",
    "clear_cache",
    "cache_stats",
    "CachedResponse",
]
