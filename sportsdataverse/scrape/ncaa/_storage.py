"""Local filesystem coordination for NCAA captures."""

from __future__ import annotations

import os
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4


@contextmanager
def page_lock(path: Path) -> Iterator[None]:
    """Serialize the check and publication (or repair) of pages in this directory.

    Keep the lock file in place. Unlinking it while another worker waits would
    let a third worker lock a different inode. Closing releases the OS lock even
    on failure. No request or compression runs inside this critical section.
    """
    with (path.parent / ".sdv-pages.lock").open("a+b") as lock:
        if sys.platform == "win32":
            import msvcrt

            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_LOCK, 1)
        else:
            import fcntl

            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        yield


@contextmanager
def staged_file(path: Path) -> Iterator[Path]:
    """Give each write its own sibling file and clean up on failure."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{uuid4().hex}.tmp")
    tmp.touch(exist_ok=False)
    try:
        yield tmp
    finally:
        tmp.unlink(missing_ok=True)


def publish(tmp: Path, path: Path) -> None:
    """Replace with a closed sibling. Windows readers can briefly deny replacement."""
    # Even a negative page is gzip-encoded. A zero-byte staging file means
    # the writer returned without producing a capture.
    if not tmp.stat().st_size:
        raise ValueError(f"Refusing to publish an empty capture to {path}")
    if sys.platform == "win32":
        for delay in (0.01, 0.02, 0.04, 0.08, 0.16):
            if _try_replace(tmp, path):
                return
            time.sleep(delay)
    os.replace(tmp, path)


def _try_replace(tmp: Path, path: Path) -> bool:
    try:
        os.replace(tmp, path)
    except PermissionError:
        return False
    return True


@contextmanager
def atomic_output(path: Path) -> Iterator[Path]:
    """Publish the completed file only on a successful exit."""
    with staged_file(path) as tmp:
        yield tmp
        publish(tmp, path)
