"""KenPom transport: a dead session's login page is a failed fetch, not data (A-M19, task 4.4).

``tests/fixtures/kenpom/summary_logged_out.html`` is what kenpom.com answers a member page
with when the session cookie is missing, expired, or replaced by a second login (KenPom keeps
one live session per account): HTTP 200, the login form, no table. Before task 4.4 the
logged-out check ran only inside ``login()``, so ``get_html`` handed this page to
``parse_kenpom_page`` and a caller got ``{}`` with no exception, from a cached session that
kept failing for its whole 30-minute life.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import List

import polars as pl
import pytest
import requests

from sportsdataverse import _subscription_http as sh
from sportsdataverse.errors import AssetFetchError
from sportsdataverse.mbb import kenpom_runtime

_FIX = Path(__file__).resolve().parents[1] / "fixtures" / "kenpom"
_LOGGED_OUT = (_FIX / "summary_logged_out.html").read_text(encoding="utf-8")
_MEMBER_PAGE = (_FIX / "ratings_2025.trim.html").read_text(encoding="utf-8")


class _LoginSession:
    """A ``requests.Session`` stand-in whose login round trip succeeds."""

    def __init__(self) -> None:
        self.headers: dict = {}
        self.proxies: dict = {}

    def _answer(self, text: str) -> requests.Response:
        resp = requests.Response()
        resp.status_code = 200
        resp._content = text.encode("utf-8")
        resp.encoding = "utf-8"
        return resp

    def get(self, url, **kwargs):
        return self._answer('<form action="handlers/login_handler.php"><input name="email"></form>')

    def post(self, url, data=None, headers=None, **kwargs):
        return self._answer("<html><body>Welcome back</body></html>")


@pytest.fixture
def logins(monkeypatch) -> List[_LoginSession]:
    """Every session a login created; credentials from the environment, cache cleared."""
    created: List[_LoginSession] = []

    def _new() -> _LoginSession:
        created.append(_LoginSession())
        return created[-1]

    monkeypatch.setenv("KENPOM_EMAIL", "u@example.com")
    monkeypatch.setenv("KENPOM_PW", "fake-pw")
    monkeypatch.setattr("sportsdataverse._subscription_http.requests.Session", _new)
    sh.clear_session_cache()
    yield created
    sh.clear_session_cache()


def _serve(monkeypatch, body: str) -> None:
    def download(url, **kwargs):
        resp = requests.Response()
        resp.status_code = 200
        resp._content = body.encode("utf-8")
        resp.encoding = "utf-8"
        resp.url = url
        return resp

    monkeypatch.setattr("sportsdataverse._subscription_http.download", download)


def test_the_captured_logged_out_page_is_the_login_form() -> None:
    assert sh._looks_logged_out(_LOGGED_OUT, kenpom_runtime.KENPOM)
    assert kenpom_runtime.parse_kenpom_page(_LOGGED_OUT) == {}  # what callers got before 4.4


def test_logged_out_page_raises_instead_of_parsing(monkeypatch, logins) -> None:
    _serve(monkeypatch, _LOGGED_OUT)
    with pytest.raises(AssetFetchError, match=r"KenPom answered kenpom.com/summary.php with its logged-out page"):
        kenpom_runtime._get("https://kenpom.com/summary.php", {"y": 2025})


def test_logged_out_page_drops_the_cached_session(monkeypatch, logins) -> None:
    _serve(monkeypatch, _LOGGED_OUT)
    with pytest.raises(AssetFetchError):
        kenpom_runtime._get("https://kenpom.com/summary.php", {"y": 2025})
    assert sh._sessions == {}
    _serve(monkeypatch, _MEMBER_PAGE)
    kenpom_runtime._get("https://kenpom.com/summary.php", {"y": 2025})
    assert len(logins) == 2  # the dead session was not reused: the second call logged in again


def test_member_page_is_not_mistaken_for_logged_out(monkeypatch, logins) -> None:
    _serve(monkeypatch, _MEMBER_PAGE)
    assert kenpom_runtime._get("https://kenpom.com/index.php", {"y": 2025}) == _MEMBER_PAGE
    assert len(logins) == 1 and len(sh._sessions) == 1  # the live session stays cached


# winprob.php draws its chart from an embedded script, not a table: a real capture of game 3577
# (Kansas at Baylor, 2025-02-01; captured 2026-12-15, README "Re-captures") through the port of hoopR's
# kp_winprob().
_WINPROB = json.loads((_FIX / "win_probability.json").read_text(encoding="utf-8"))


def test_win_probability_parses_the_embedded_script() -> None:
    wp = kenpom_runtime.parse_kenpom_win_probability(_WINPROB)
    assert set(wp) == {"winprob_dataset", "game_data", "runs"}
    plays, game, runs = wp["winprob_dataset"], wp["game_data"], wp["runs"]
    assert plays.height == 152 and runs.height == 5 and game.height == 1
    assert plays.columns[:9] == [
        "period",
        "wp",
        "time_left",
        "visitor_score",
        "home_score",
        "visitor_scoring",
        "home_scoring",
        "possession_team",
        "possession_number",
    ]
    assert plays.row(0, named=True)["wp"] == 0.5337 and plays.row(0, named=True)["time_left"] == 40.0
    last = plays.row(-1, named=True)
    assert (last["visitor_score"], last["home_score"], last["wp"]) == (70, 81, 0.0)  # Baylor won: visitor WP 0
    g = game.row(0, named=True)
    assert (g["team1"], g["team2"], g["team1score"], g["team2score"]) == ("Kansas", "Baylor", 70, 81)
    assert (g["venue"], g["city"], g["date"]) == ("Foster Pavilion", "Waco, TX", "2025-02-01")
    assert runs.row(0, named=True) == {
        "start": 35.53,
        "end": 29.23,
        "visitor": 22,
        "home": 3,
        "game_id": 3577,
        "year": 2025,
    }
    for frame in wp.values():  # one id dtype across the three frames, so they join
        assert frame.schema["game_id"] == pl.Int64 and frame["game_id"].unique().to_list() == [3577]


def test_win_probability_without_the_script_is_empty() -> None:
    assert kenpom_runtime.parse_kenpom_win_probability(_MEMBER_PAGE) == {}
    assert kenpom_runtime.parse_kenpom_page(_WINPROB) == {}  # why the generic parser could not serve this page


# A logged-in account whose subscription lapsed gets a renewal notice for every member page (HTTP 200, no login
# form), which parsed to {} without a word. README "Lapsed-subscription notice": reconstructed from the real page.
_LAPSED = (_FIX / "subscription_lapsed_notice.html").read_text(encoding="utf-8")


def test_lapsed_notice_is_not_the_logged_out_page() -> None:
    assert not sh._looks_logged_out(_LAPSED, kenpom_runtime.KENPOM)  # why the logged-out check missed it
    assert kenpom_runtime.parse_kenpom_page(_LAPSED) == {}  # what callers got before


def test_lapsed_notice_raises_and_names_the_renewal(monkeypatch, logins) -> None:
    _serve(monkeypatch, _LAPSED)
    with pytest.raises(
        AssetFetchError, match=r"subscribers-only notice: the account is logged in but its subscription has lapsed"
    ):
        kenpom_runtime._get("https://kenpom.com/winprob.php", {"g": 3577, "y": 2025})
    assert len(logins) == 1  # logged in once; a fresh login would get the same notice, so none is attempted


def test_member_page_is_not_mistaken_for_lapsed() -> None:
    import re

    assert not re.search(kenpom_runtime.KENPOM.lapsed_marker, _MEMBER_PAGE)
    assert not re.search(kenpom_runtime.KENPOM.lapsed_marker, _WINPROB)
