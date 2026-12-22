"""Chromium profile folders of the stats.ncaa.org browser transports: naming, ownership, cleanup and shared files."""

from __future__ import annotations

import os
import re
import shutil
import struct
import time
from pathlib import Path

_PROFILE_PREFIX = "ncaa_pw_"
#: Unmarked profiles older sdv-py left behind under another name: the vendor transport in
#: :mod:`sportsdataverse.scrape.ncaa.canary` created ``patchright_udd_*`` and never removed them
#: (about 11,000 a day, 2.6 MB each, on the 2026-11 droplet). Swept like any unmarked profile.
_LEGACY_PROFILE_PREFIXES = ("patchright_udd_",)
_OWNER_FILE = ".sdv_owner_pid"
_UNMARKED_MAX_AGE_S = 86_400


#: The files every page loads: the site's script and stylesheet, and its performance-monitor script.
_SHARED_FILE_RE = re.compile(
    r"https://(?:stats\.ncaa\.org/assets/[^?#]+\.(?:js|css)|s\.go-mpulse\.net/boomerang/[^?#]+)$"
)
_CACHE_SUBDIR = Path("Default", "Cache", "Cache_Data")
_CACHE_MAGIC = 0xFCFB6D1BA7725C30  # Chromium "simple" cache entry: magic, version, key length, key hash, padding, key
_shared_files: dict[str, bytes] = {}


def _keep_shared_files(profile: str | Path) -> None:
    """Remember the shared files in a closed browser's cache for :func:`_seed_shared_files`.

    Nothing else is taken. A page's ETag is unique to the session that got it, and the next session would send
    it back in ``If-None-Match``, which links two exit IPs (seen live 2026-12-21 with a whole cache kept).
    A cache in another format (Chromium's on Windows and macOS) yields nothing, so launches start empty there.
    """
    cache = Path(profile, _CACHE_SUBDIR)
    try:
        kept = {f.name: f.read_bytes() for f in cache.glob("*_0") if _SHARED_FILE_RE.search(_cache_key(f))}
        if kept:
            _shared_files.update(kept, index=(cache / "index").read_bytes())
    except OSError:  # Chromium may still be writing into it
        return


def _cache_key(entry: Path) -> str:
    with entry.open("rb") as f:
        head = f.read(24)
        if len(head) < 24:
            return ""
        magic, _version, key_length = struct.unpack_from("<QII", head)
        return f.read(key_length).decode("utf-8", "replace") if magic == _CACHE_MAGIC else ""


def _seed_shared_files(profile: str | Path) -> None:
    """Put the remembered files into a new profile's cache, before its browser starts.

    They were 518 of the 564 KB of proxy traffic a session cost before its first page (2026-12-21).
    """
    if _shared_files:
        cache = Path(profile, _CACHE_SUBDIR)
        cache.mkdir(parents=True, exist_ok=True)
        for name, data in _shared_files.items():
            (cache / name).write_bytes(data)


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
