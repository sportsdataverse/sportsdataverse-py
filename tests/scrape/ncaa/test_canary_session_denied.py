"""The canary's own browser transports stop at an Akamai session denial (#1039 follow-up).

Both used the size-only unsolved rule, so a ~400-byte 403 "Access Denied" spent every
solve attempt on a refused session. They now drop the session and raise
``_SessionDeniedError``, which ``classify_error`` scores as CHALLENGE, like the
production fetcher.
"""

from pathlib import Path

import pytest

from sportsdataverse.mbb.mbb_ncaa_fetch import _SessionDeniedError
from sportsdataverse.scrape.ncaa.canary import (
    CHALLENGE,
    _ManagedCdpTransport,
    _PatchrightTransport,
    classify_error,
)

_DENIED = (
    Path(__file__).resolve().parents[2] / "fixtures" / "ncaa" / "capture" / "access_denied_box_score_385627.html"
).read_text(encoding="utf-8")
_URL = "https://stats.ncaa.org/contests/1/box_score"


class _DeniedPage:
    """Every in-page fetch answers the real 403 denial page; counts fetches."""

    def __init__(self) -> None:
        self.fetches = 0

    def goto(self, url: str, **kw: object) -> None:
        pass

    def wait_for_timeout(self, ms: int) -> None:
        pass

    def evaluate(self, js: str, url: str) -> dict:
        self.fetches += 1
        return {"status": 403, "text": _DENIED}


@pytest.mark.parametrize("cls", [_PatchrightTransport, _ManagedCdpTransport])
def test_canary_transport_stops_at_a_session_denial(cls: type, monkeypatch: pytest.MonkeyPatch) -> None:
    t = cls.__new__(cls)  # skip __init__: it would start a browser
    t.challenge_wait_ms, t.nav_timeout_ms, t.solve_attempts = 0, 1000, 3
    page = _DeniedPage()
    t._page = page
    closed: "list[bool]" = []
    monkeypatch.setattr(t, "_ensure", lambda *a: None)
    monkeypatch.setattr(t, "close", lambda: closed.append(True))

    with pytest.raises(_SessionDeniedError) as exc:
        t(_URL, {}, {})

    assert page.fetches == 1  # not solve_attempts
    assert closed == [True]  # the next call starts a fresh session
    assert classify_error(exc.value) == CHALLENGE


class _AnswerPage(_DeniedPage):
    def __init__(self, body: str) -> None:
        super().__init__()
        self.body = body

    def evaluate(self, js: str, url: str) -> dict:
        self.fetches += 1
        return {"status": 200, "text": self.body}


@pytest.mark.parametrize(
    "body",
    ["Play by play not available", "Contest not found Couldn't find Contest with 'id'=6646892", "Contest not found"],
)
@pytest.mark.parametrize("cls", [_PatchrightTransport, _ManagedCdpTransport])
def test_canary_transport_returns_a_short_answer(cls: type, body: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """A short stats.ncaa.org answer is not a stub: the cron's decodo_patchright transport spent the
    whole proxy pool on deleted contest 6646892 and halted every MBB capture from 2026-11-01."""
    t = cls.__new__(cls)
    t.challenge_wait_ms, t.nav_timeout_ms, t.solve_attempts = 0, 1000, 3
    t._page = page = _AnswerPage(body)
    monkeypatch.setattr(t, "_ensure", lambda *a: None)

    assert t(_URL, {}, {}) == (200, body)
    assert page.fetches == 1


@pytest.mark.parametrize("managed", [False, True])
@pytest.mark.parametrize("partial_start", [False, True])
def test_teardown_is_ordered_and_preserves_the_original_error(managed, partial_start, monkeypatch):
    import sys
    from types import SimpleNamespace
    from unittest.mock import Mock

    from sportsdataverse.scrape.ncaa import canary

    html = (Path(__file__).resolve().parents[2] / "fixtures/ncaa/bigballr/html/team_609554.html").read_text(
        encoding="utf-8"
    )
    calls = []

    def fail_close():
        calls.append("close")
        raise RuntimeError("close failed")

    def stop():
        calls.append("stop")
        raise RuntimeError("stop failed")

    driver = Mock(stop=stop)
    browser = Mock(close=fail_close)
    startup_error = RuntimeError("page startup failed")
    if managed:
        session = _ManagedCdpTransport("")
        driver.chromium.connect_over_cdp.return_value = browser
        if partial_start:
            browser.new_page.side_effect = startup_error
        api = SimpleNamespace(sync_playwright=lambda: SimpleNamespace(start=lambda: driver))
        monkeypatch.setitem(sys.modules, "playwright.sync_api", api)
    else:
        session = _PatchrightTransport()

        def launch(proxy):
            session._pw = driver
            session._ctx = browser
            if partial_start:
                raise startup_error
            session._page = Mock()

        monkeypatch.setattr(session, "_launch", launch)
        session._atexit_registered = True

    monkeypatch.setattr(canary, "_raw_fetch", lambda *args: (200, html))
    if partial_start:
        with pytest.raises(RuntimeError) as raised:
            session(_URL, {}, {})
        assert raised.value is startup_error
    else:
        with session:
            assert session(_URL, {}, {}) == (200, html)
    session.close()
    assert calls == ["close", "stop"]
    assert session._pw is session._page is None
    assert (session._browser if managed else session._ctx) is None
