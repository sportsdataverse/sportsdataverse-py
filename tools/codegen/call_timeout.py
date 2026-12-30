"""Bound autodoc example calls on Unix main threads and Windows or worker threads."""

from __future__ import annotations

import sys
from collections.abc import Callable
from concurrent.futures import Future
from typing import TypeVar

_T = TypeVar("_T")


class CallTimeout(BaseException):
    """Raised by :func:`call_with_timeout`. A ``BaseException`` on purpose: the alarm raises it
    inside the call, and the HTTP layer (``dl_utils.download``) retries on any ``Exception``, which
    would swallow a plain ``TimeoutError`` and retry the stalled call with no alarm left."""


def call_with_timeout(thunk: Callable[[], _T], seconds: float) -> _T:
    """``thunk()``, raising :class:`CallTimeout` after ``seconds`` (0 = no limit).

    stats.nba.com stalls rather than failing on a datacenter IP; one such call must not
    hang the whole capture run. SIGALRM interrupts the call on the main thread; elsewhere
    (Windows, a worker thread) :func:`call_in_thread` stops waiting for it."""
    import signal
    import threading

    if not seconds:
        return thunk()
    if (
        sys.platform == "win32"
        or not hasattr(signal, "SIGALRM")
        or not hasattr(signal, "setitimer")
        or not hasattr(signal, "ITIMER_REAL")
        or threading.current_thread() is not threading.main_thread()
    ):
        return call_in_thread(thunk, seconds)

    def _alarm(*_: object) -> None:
        raise CallTimeout(f"no answer within {seconds:g}s (SDV_AUTODOC_CALL_TIMEOUT)")

    old = signal.signal(signal.SIGALRM, _alarm)
    try:
        signal.setitimer(signal.ITIMER_REAL, seconds)
        return thunk()
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, old)


def call_in_thread(thunk: Callable[[], _T], seconds: float) -> _T:
    """``thunk()`` on a daemon thread, raising :class:`CallTimeout` if it has not returned in ``seconds`` (> 0).

    The fallback where SIGALRM cannot interrupt the call. Its exception, if any, is re-raised here. A call
    that times out is not stopped: it keeps running, and its result is dropped."""
    import threading

    result: Future[_T] = Future()

    def run() -> None:
        try:
            result.set_result(thunk())
        except BaseException as e:  # noqa: BLE001 -- handed back to the caller as is
            result.set_exception(e)

    # A stalled call keeps its thread and socket until it returns or the process exits.
    worker = threading.Thread(target=run, name="autodoc-call", daemon=True)
    worker.start()
    worker.join(seconds)
    if not result.done():
        raise CallTimeout(f"no answer within {seconds:g}s (SDV_AUTODOC_CALL_TIMEOUT)")
    return result.result()
