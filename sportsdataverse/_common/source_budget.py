"""Shared deadline and failure reporting for basketball and football source adapters."""

from __future__ import annotations

import math
import os
import threading
import time
from collections.abc import Callable
from concurrent.futures import Future
from dataclasses import dataclass
from typing import TypeVar

from polars.exceptions import PolarsError

from sportsdataverse.errors import SportsDataverseError

_Context = TypeVar("_Context")
_Result = TypeVar("_Result")


@dataclass
class Attempt:
    """One source tried during dispatch."""

    source: str
    ok: bool
    error: str | None = None
    seconds: float = 0.0


class SourceUnavailable(Exception):
    """An adapter could not produce a summary (fetch failed, id unmapped, not implemented)."""


# A malformed payload, missing feed, network failure or rejected frame can
# be specific to one source. Do not swallow broken call signatures, missing
# attributes, assertions or undefined names by trying another adapter.
SOURCE_FAILURES = (SourceUnavailable, SportsDataverseError, OSError, RuntimeError, ValueError, LookupError, PolarsError)


class AllSourcesFailed(Exception):
    """Every source in the fall-through order failed; ``attempts`` says why."""

    def __init__(self, league: str, espn_id: int, attempts: list[Attempt]) -> None:
        self.league, self.espn_id, self.attempts = league, espn_id, attempts
        detail = "; ".join(f"{a.source}: {a.error}" for a in attempts)
        super().__init__(f"{league} {espn_id}: no source produced a game ({detail})")


#: Seconds the non-ESPN sources of one dispatch call may take together, counted from the
#: first one tried; ``0`` or a negative value turns the budget off. A source that has not produced its
#: summary when the budget runs out is abandoned and every source left is skipped, so ESPN, the
#: terminal fallback (never budgeted), gets its turn. The HTTP layer bounds each request, but an
#: adapter makes several, each with retries, so a stalled host could otherwise hold a request for a
#: minute or more. Adapters take 0.1-1.5 s and a source's processor run another 1-4 s, which count too.
SOURCE_TIMEOUT_ENV = "SDV_PY_SOURCE_TIMEOUT"
#: The budget when :data:`SOURCE_TIMEOUT_ENV` is unset, empty or not a finite number.
SOURCE_TIMEOUT_DEFAULT = 15.0
#: Below this much budget an alternate is skipped rather than started and abandoned at once.
_MIN_ATTEMPT_SECONDS = 0.25


def _source_timeout() -> float | None:
    """The alternates' budget in seconds (``$SDV_PY_SOURCE_TIMEOUT``), or None when it is off."""
    raw = os.environ.get(SOURCE_TIMEOUT_ENV)
    try:
        seconds = float(raw) if raw else SOURCE_TIMEOUT_DEFAULT
    except ValueError:
        seconds = SOURCE_TIMEOUT_DEFAULT
    if not math.isfinite(seconds):
        seconds = SOURCE_TIMEOUT_DEFAULT
    return seconds if seconds > 0 else None


class _Budget:
    """One dispatch call's clock for its non-ESPN sources; starts at the first one.

    ``enabled=False`` (no fall-through: nothing to hand over to, as in the parity runs) leaves it off,
    so a slow but correct source is waited for rather than reported unavailable.
    """

    def __init__(self, enabled: bool = True) -> None:
        self.seconds = _source_timeout() if enabled else None
        self.deadline: float | None = None

    def remaining(self) -> float | None:
        if self.seconds is None:
            return None
        if self.deadline is None:
            self.deadline = time.monotonic() + self.seconds
        return self.deadline - time.monotonic()


def _call_adapter(
    adapter: Callable[[str, int, _Context], _Result],
    league: str,
    espn_id: int,
    ctx: _Context,
    src: str,
    budget: _Budget,
) -> _Result:
    """Run a non-ESPN adapter within ``budget``. ESPN, an injected payload and an unset budget run inline.

    An injected payload is the offline path (Game on Paper passes none); an adapter that fills a
    partial payload's missing keys does so inline and unbudgeted.

    An adapter past the budget is abandoned, not killed (a blocking request cannot be
    interrupted). It runs on a daemon thread, so it never holds up a worker's exit, and finishes in
    the background within the HTTP layer's own bounds (``SDV_PY_HTTP_TIMEOUT`` and retries; the
    library defaults allow minutes), still running its CPU-bound adapt step if the fetch returns,
    with the result discarded. One thread per attempt: an abandoned one cannot starve the next
    source. Ceiling: a host that stalls on every request leaves one thread per request until the
    HTTP timeouts end it -- pass a deadline into ``download`` if that ever matters.
    """
    if src == "espn" or getattr(ctx, "payload", None) is not None:
        return adapter(league, espn_id, ctx)
    remaining = budget.remaining()
    if remaining is None:
        return adapter(league, espn_id, ctx)
    if remaining < _MIN_ATTEMPT_SECONDS:
        raise SourceUnavailable(f"skipped: the alternate sources' {budget.seconds:g}s is spent ({SOURCE_TIMEOUT_ENV})")
    result: Future[_Result] = Future()

    def run() -> None:
        try:
            result.set_result(adapter(league, espn_id, ctx))
        except BaseException as exc:  # noqa: BLE001 - Future.result() re-raises on the calling thread
            result.set_exception(exc)

    worker = threading.Thread(target=run, name=f"sdv-source-{league}-{src}", daemon=True)
    worker.start()
    worker.join(remaining)
    if worker.is_alive():
        raise SourceUnavailable(
            f"{src} gave no game within the alternate sources' {budget.seconds:g}s ({SOURCE_TIMEOUT_ENV})"
        )
    return result.result()
