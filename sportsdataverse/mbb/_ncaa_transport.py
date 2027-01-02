"""Classify NCAA browser responses and transport failures without loading a browser driver.

The fetcher owns retry budgets, cache writes and session rotation. A malformed
response should reach the caller even if closing the browser also fails.
"""

from __future__ import annotations

import logging
from urllib.parse import urlsplit

from sportsdataverse.errors import AssetFetchError

logger = logging.getLogger(__name__)


class _ServerErrorAnswer(RuntimeError):
    """One clean HTTP 5xx on this proxy: rotated on, and counted per fetch like _TermsAcceptError."""


class _TermsAcceptError(RuntimeError):
    """A Terms click-through failed on this proxy (a tunnel error, a truncated or
    changed form). An ordinary transport error -- the fetch layer rotates -- but
    counted per fetch, so a form that fails on every proxy stops early."""


class _SessionDeniedError(RuntimeError):
    """Akamai refused this browser session (see :func:`_is_session_denied`). An
    ordinary transport error: the fetch layer rotates on it and does not retire the
    proxy. The observed denials follow the session, and the ~400-byte page was never
    retired before either."""


# Chromium's error for an in-page fetch() that died at the network layer. A
# residential exit drops the odd request (seen ~once per 15 min at 8 shards), and
# rotating on it relaunches the browser AND spends a fresh Terms acceptance from
# the site-wide budget -- so retry once on the same page first. A second drop in a
# row is the proxy, and raises (rotates) exactly as before.
_DROPPED_FETCH = "TypeError: Failed to fetch"


# Chromium's error for reading a response's body after the page has moved on. Seen on the page behind the Terms form,
# which is then asked for in the page.
_LOST_BODY = "No resource with given identifier found"


# What a browser transport raises when the request, the page or the bot check failed on this proxy. Matched
# anywhere in the message: the driver puts "Page.evaluate: " in front of its errors, and the capture transports
# their own label ("patchright: bm-verify not passed after 4 attempts").
_RETRYABLE_BROWSER_TEXTS = (
    _DROPPED_FETCH,
    "net::ERR_",
    "Target page, context or browser has been closed",
    "Execution context was destroyed",  # the challenge page reloads itself while a fetch is running
    "Page crashed",
    "Target crashed",
    "bm-verify not passed after ",
)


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
    return type(exc).__name__ == "TimeoutError" or any(text in message for text in _RETRYABLE_BROWSER_TEXTS)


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
