"""Chromium profile folders of the stats.ncaa.org browser transports (naming, ownership, cleanup, shared files), and the
switch that keeps the browser's own traffic off the proxy."""

from __future__ import annotations

import logging
import os
import re
import shutil
import struct
import time
import zlib
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

_PROFILE_PREFIX = "ncaa_pw_"
#: Unmarked profiles older sdv-py left behind under another name: the vendor transport in
#: :mod:`sportsdataverse.scrape.ncaa.canary` created ``patchright_udd_*`` and never removed them
#: (about 11,000 a day, 2.6 MB each, on the 2026-11 droplet). Swept like any unmarked profile.
_LEGACY_PROFILE_PREFIXES = ("patchright_udd_",)
_OWNER_FILE = ".sdv_owner_pid"
_UNMARKED_MAX_AGE_S = 86_400


#: The files every page loads: the site's script and stylesheet, and its performance-monitor script.
_SHARED_FILE_RE = re.compile(
    r"https://(?:stats\.ncaa\.org/assets/[^?#]+\.(?P<kind>js|css)|s\.go-mpulse\.net/boomerang/[^?#]+)"
)
#: Response headers a remembered file keeps. The rest are blanked: Akamai's ``Server-Timing`` holds a request ID
#: that the monitor script reports back, and an ``ETag`` or a new header could name the session too.
_KEPT_HEADERS = frozenset(
    b"access-control-allow-origin cache-control content-encoding content-length content-type date expires "
    b"last-modified vary".split()
)
_CACHE_SUBDIR = Path("Default", "Cache", "Cache_Data")
# Chromium's "simple" cache entry: header (magic, version, key length, key hash, padding), key, body, end record,
# response headers, SHA-256 of the key (if flag 2), end record. An end record is magic, flags, CRC-32, size, padding.
_CACHE_MAGIC = 0xFCFB6D1BA7725C30
_CACHE_END_MAGIC = 0xF4FA6F45970D41D8
_CACHE_RECORD = 24
_shared_files: dict[str, tuple[str, bytes]] = {}  # one per kind, so a site deploy replaces the old file


def _keep_shared_files(profile: str | Path) -> None:
    """Remember the shared files in a closed browser's cache for :func:`_seed_shared_files`.

    Nothing else is taken. A page's ETag is unique to the session that got it, and the next session would send
    it back in ``If-None-Match``, which links two exit IPs (seen live 2026-12-21 with a whole cache kept).
    A cache in another format (Chromium's on Windows and macOS) yields nothing, so launches start empty there.
    """
    cache = Path(profile, _CACHE_SUBDIR)
    try:
        # Oldest first: after a site deploy the old file is still in the cache it was seeded into, and the new one wins.
        for file in sorted(cache.glob("*_0"), key=lambda f: f.stat().st_mtime_ns):
            shared = _SHARED_FILE_RE.fullmatch(_cache_key(file).rpartition(" ")[2])
            entry = _without_session(file.read_bytes()) if shared else None
            if shared and entry:
                _shared_files["index"] = ("index", (cache / "index").read_bytes())
                _shared_files[shared["kind"] or "monitor"] = (file.name, entry)
    except OSError:  # Chromium may still be writing into it
        return


def _cache_key(file: Path) -> str:
    with file.open("rb") as f:
        head = f.read(_CACHE_RECORD)
        if len(head) < _CACHE_RECORD:
            return ""
        magic, _version, key_length = struct.unpack_from("<QII", head)
        return f.read(key_length).decode("utf-8", "replace") if magic == _CACHE_MAGIC else ""


def _without_session(entry: bytes) -> bytes | None:
    """*entry* with every header outside :data:`_KEPT_HEADERS` blanked; ``None`` if it is cut off or damaged."""
    try:
        end = len(entry) - _CACHE_RECORD
        magic, flags, crc, size = struct.unpack_from("<QIII", entry, end)
        start = end - 32 * bool(flags & 2) - size
        body_magic, _flags, body_crc, _size = struct.unpack_from("<QIII", entry, start - _CACHE_RECORD)
    except struct.error:
        return None
    body = entry[_CACHE_RECORD + struct.unpack_from("<I", entry, 12)[0] : start - _CACHE_RECORD]
    meta = entry[start : start + size]
    head, found, rest = meta.partition(b"HTTP/1.")
    lines = (found + rest).partition(b"\0\0")[0].split(b"\0")
    intact = magic == body_magic == _CACHE_END_MAGIC and zlib.crc32(meta) == crc and zlib.crc32(body) == body_crc
    if not intact or b"content-length:%d" % len(body) not in (x.lower().replace(b" ", b"") for x in lines):
        return None
    kept = [x if i == 0 or x.partition(b":")[0].lower() in _KEPT_HEADERS else _blank(x) for i, x in enumerate(lines)]
    clean = b"\0".join(kept)
    meta = head + clean + meta[len(head) + len(clean) :]
    return (
        entry[:start] + meta + entry[start + size : end + 12] + struct.pack("<I", zlib.crc32(meta)) + entry[end + 16 :]
    )


def _blank(line: bytes) -> bytes:
    """A header of the same length that says nothing: Chromium stores the lengths."""
    return b"x:".ljust(len(line), b"x")


def _seed_shared_files(profile: str | Path) -> None:
    """Put the remembered files into a new profile's cache, before its browser starts.

    They were 518 of the 564 KB of proxy traffic a session cost before its first page (2026-12-21).
    """
    files = list(_shared_files.values())
    cache = Path(profile, _CACHE_SUBDIR)
    try:
        if files:
            cache.mkdir(parents=True, exist_ok=True)
        for name, data in files:
            (cache / name).write_bytes(data)
    except OSError as exc:  # it only saves traffic: launch without
        logger.warning("could not seed the browser cache: %s", exc)


def _pid_alive(pid: int) -> bool:
    """True unless ``pid`` is certainly gone (a PID we may not signal is alive)."""
    if os.name == "nt":
        # On Windows os.kill(pid, 0) is not a probe: 0 is CTRL_C_EVENT, which would
        # interrupt that process group. Treat every owner as alive there.
        return True
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _sweep_orphan_profiles(root: str) -> int:
    """Remove ``ncaa_pw_*`` (and legacy ``patchright_udd_*``) Chromium profiles whose owner is gone.

    ``close()``, ``atexit`` and GC finalizers cannot run when a scraper is
    SIGKILLed (OOM, pkill, a killed shard), so each such exit stranded one
    ~8 MB profile in TMPDIR -- 48 in one day of backfill restarts (2026-09-25).
    Each profile records its owner's PID, so this never touches a live
    process's profile; a recycled PID only errs toward keeping a dir.
    Unmarked dirs (created before the marker) go once they are a day old.
    Returns the number removed.
    """
    removed = 0
    dirs = [d for prefix in (_PROFILE_PREFIX, *_LEGACY_PROFILE_PREFIXES) for d in Path(root).glob(f"{prefix}*")]
    for d in dirs:
        try:
            owner = int((d / _OWNER_FILE).read_text())
        except (OSError, ValueError):
            owner = None
        try:
            if owner is None and time.time() - d.stat().st_mtime < _UNMARKED_MAX_AGE_S:
                continue
        except OSError:
            continue
        if owner is not None and _pid_alive(owner):
            continue
        shutil.rmtree(d, ignore_errors=True)
        removed += 1
    return removed


# Chrome's own service calls and the page's analytics beacons, never the answer or the bm-verify sensor (that is
# served from stats.ncaa.org itself). Measured at 31% of a capture's metered traffic (December 2026).
_NOISE_HOSTS = (
    "google.com",
    "googleapis.com",
    "gstatic.com",
    "gvt1.com",
    "google-analytics.com",
    "googletagmanager.com",
    "go-mpulse.net",
    "akstat.io",
    "akamaihd.net",
)


def _block_noise(launch_kwargs: dict[str, Any]) -> None:
    """Keep :data:`_NOISE_HOSTS` off a metered proxy, when ``SDV_PY_NCAA_BLOCK_NOISE=1`` (off by default).

    The hosts are taken off the proxy and then made unresolvable, so their requests fail inside the browser: nothing
    is sent through the proxy, and nothing leaves from this machine's own address. Without a proxy nothing changes.
    """
    proxy = launch_kwargs.get("proxy")
    if not proxy or os.environ.get("SDV_PY_NCAA_BLOCK_NOISE", "").strip().lower() not in {"1", "true", "yes"}:
        return
    proxy["bypass"] = ",".join(f"{h},.{h}" for h in _NOISE_HOSTS)
    rules = " , ".join(f"MAP {h} ~NOTFOUND , MAP *.{h} ~NOTFOUND" for h in _NOISE_HOSTS)
    launch_kwargs["args"] = [*launch_kwargs.get("args", ()), f"--host-resolver-rules={rules}"]
