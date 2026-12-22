"""Chromium profile and cache folders of the stats.ncaa.org browser transports: naming, ownership and cleanup."""

from __future__ import annotations

import atexit
import os
import shutil
import tempfile
import time
from functools import lru_cache
from pathlib import Path

_PROFILE_PREFIX = "ncaa_pw_"
#: Unmarked profiles older sdv-py left behind under another name: the vendor transport in
#: :mod:`sportsdataverse.scrape.ncaa.canary` created ``patchright_udd_*`` and never removed them
#: (about 11,000 a day, 2.6 MB each, on the 2026-11 droplet). Swept like any unmarked profile.
_LEGACY_PROFILE_PREFIXES = ("patchright_udd_",)
_OWNER_FILE = ".sdv_owner_pid"
#: Starts with the profile prefix, so the sweep below also reaps the cache of a killed run.
_CACHE_PREFIX = f"{_PROFILE_PREFIX}cache_"
_UNMARKED_MAX_AGE_S = 86_400


@lru_cache(maxsize=None)
def _cache_dir(root: str) -> str:
    cache = tempfile.mkdtemp(prefix=_CACHE_PREFIX, dir=root)
    Path(cache, _OWNER_FILE).write_text(str(os.getpid()))
    atexit.register(shutil.rmtree, cache, ignore_errors=True)
    return cache


def _cache_args() -> list[str]:
    """Chromium flags that keep the HTTP cache of this process's browsers between launches.

    Every launch has a new profile, so no cookie links two exit IPs, and a new profile starts with an empty
    cache: each session downloaded the site's one script and one stylesheet again, 461 of its 564 KB of proxy
    traffic. With the cache kept a second session cost 43 KB (measured 2026-12-21). One folder per process,
    because two running Chromiums cannot share one.
    """
    return [f"--disk-cache-dir={_cache_dir(tempfile.gettempdir())}", "--disk-cache-size=67108864"]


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
