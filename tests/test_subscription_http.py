"""Offline tests for the subscription-scraping layer (KenPom + Her Hoop Stats).

No network and no credentials: the login flow is driven through an injected
``requests.Session`` double, and the table parsing runs on inline HTML shaped
like the real pages (a two-row ``<thead>`` with unlabeled rank columns, which
is the whole reason hoopR carries ~44 hardcoded header vectors).
"""

from __future__ import annotations

import polars as pl
import pytest
import requests

from sportsdataverse._html_tables import _clean_name, _dedupe_headers, html_tables
from sportsdataverse._subscription_http import (
    clear_session_cache,
    login,
    resolve_credentials,
    resolve_proxy,
)
from sportsdataverse.mbb.kenpom_runtime import KENPOM, _depth_chart_table, parse_kenpom_page
from sportsdataverse.wbb.herhoopstats import HERHOOPSTATS

# A KenPom-shaped ratings table: grouped two-row header, and each metric followed
# by an UNLABELED rank cell -- the exact layout rvest flattens into garbage.
KENPOM_HTML = """
<html><body>
<table id="ratings-table">
  <thead>
    <tr><th></th><th></th><th colspan="2">AdjO</th><th colspan="2">AdjD</th></tr>
    <tr><th>Rk</th><th>Team</th><th>AdjO</th><th></th><th>AdjD</th><th></th></tr>
  </thead>
  <tbody>
    <tr><td>1</td><td>Duke</td><td>128.1</td><td>1</td><td>91.2</td><td>4</td></tr>
    <tr><td>2</td><td>Houston</td><td>124.0</td><td>5</td><td>84.9</td><td>1</td></tr>
  </tbody>
</table>
<table id="nav"><tr><th>x</th></tr><tr><td>1</td></tr></table>
</body></html>
"""

# team.php-shaped page: a real <table> plus the depth chart's replacement -- a
# `const players = [...]` JSON array inside a <script> tag (KenPom dropped the
# static #dc-table depth-chart table; see hoopR's kp_team_depth_chart() source).
DEPTH_CHART_HTML = """
<html><body>
<table id="schedule-table">
  <tr><th>Date</th><th>Opponent</th></tr>
  <tr><td>11/4</td><td>Maine</td></tr>
  <tr><td>11/7</td><td>Kentucky</td></tr>
</table>
<script>
  var otherStuff = 1;
  const players = [{"playerID":"123","Name":"Cooper Flagg","Year":"Fr","Height":"6-9",
    "Weight":"205","PctPG":0,"PctSG":0,"PctSF":40,"PctPF":60,"PctC":0,"PctPoss":100,
    "FTA":"120","FG2A":"200","FG3A":"80"}];
  var moreStuff = 2;
</script>
</body></html>
"""

LOGIN_FORM = (
    '<form action="handlers/login_handler.php">'
    '<input name="email"><input type="password" name="password">'
    '<input type="hidden" name="csrfmiddlewaretoken" value="TOK123">'
    "</form>"
)
LOGGED_IN = "<html><body>Welcome back</body></html>"


def FakeResponse(text: str, status: int = 200) -> requests.Response:
    """A real ``requests.Response``: the login GET now goes through ``download`` (A-L64)."""
    resp = requests.Response()
    resp.status_code = status
    resp._content = text.encode("utf-8")
    resp.encoding = "utf-8"
    resp.headers["Content-Type"] = "text/html"
    return resp


class FakeSession:
    """Stands in for requests.Session; records the login round trip."""

    def __init__(self, post_body: str = LOGGED_IN) -> None:
        self.headers: dict = {}
        self.proxies: dict = {}
        self._post_body = post_body
        self.posted: dict = {}

    def get(self, url, **kwargs):
        return FakeResponse(LOGIN_FORM)

    def post(self, url, data=None, headers=None, **kwargs):
        self.posted = {"url": url, "data": dict(data or {}), "headers": dict(headers or {})}
        return FakeResponse(self._post_body)


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for var in (
        "KENPOM_EMAIL",
        "KENPOM_PW",
        "KP_USER",
        "KP_PW",
        "SDV_PY_KENPOM_EMAIL",
        "SDV_PY_KENPOM_PW",
        "SDV_PY_KENPOM_PROXY",
        "HERHOOPSTATS_EMAIL",
        "HERHOOPSTATS_PW",
        "SDV_PY_HERHOOPSTATS_EMAIL",
        "SDV_PY_HERHOOPSTATS_PW",
        "SDV_PY_HERHOOPSTATS_PROXY",
        "SDV_PY_PROXY",
    ):
        monkeypatch.delenv(var, raising=False)
    clear_session_cache()
    yield
    clear_session_cache()


# --- header flattening: the replacement for hoopR's 44 header_cols vectors ---


def test_dedupe_headers_names_rank_columns():
    assert _dedupe_headers(["team", "adj_o", "", "adj_d", "adj_d"]) == [
        "team",
        "adj_o",
        "adj_o_rk",
        "adj_d",
        "adj_d_rk",
    ]


def test_symbol_only_headers_are_not_mistaken_for_rank_columns():
    # A header that strips to "" is treated as an unlabeled rank cell, so "#" must
    # become a word BEFORE the non-alnum strip or it silently aliases the column
    # before it ("team", "#") -> ("team", "team_rk").
    cleaned = [_clean_name(h) for h in ["Team", "#", "PTS", "+/-", "eFG%"]]
    assert cleaned == ["team", "number", "pts", "plus_minus", "e_fg_pct"]
    assert _dedupe_headers(cleaned) == cleaned


def test_repeated_metric_preserves_the_rank_pair_and_explicit_suffix():
    names = ["adj_o", "", "adj_o", "", "adj_o_2"]
    assert _dedupe_headers(names) == ["adj_o", "adj_o_rk", "adj_o_3", "adj_o_3_rk", "adj_o_2"]


def test_dedupe_headers_never_collides():
    out = _dedupe_headers(["x", "x", "x", ""])
    assert len(set(out)) == len(out)


def test_html_tables_flattens_kenpom_two_row_header():
    frames = html_tables(KENPOM_HTML, min_rows=2)
    assert list(frames) == ["ratings_table"]  # the 1-row nav table is dropped
    df = frames["ratings_table"]
    assert df.columns == ["rk", "team", "adj_o", "adj_o_rk", "adj_d", "adj_d_rk"]
    assert df.shape == (2, 6)
    assert df["team"].to_list() == ["Duke", "Houston"]


def test_parse_kenpom_page_returns_dict_of_frames():
    frames = parse_kenpom_page(KENPOM_HTML)
    assert set(frames) == {"ratings_table"}


def test_html_tables_empty_page_is_empty_not_an_error():
    assert html_tables("<html><body>no tables</body></html>") == {}


# --- depth chart: recovered from a <script> tag, not html_tables() -----------


def test_parse_kenpom_page_extracts_depth_chart_from_script_tag():
    frames = parse_kenpom_page(DEPTH_CHART_HTML)
    assert set(frames) == {"schedule_table", "depth_chart"}
    dc = frames["depth_chart"]
    # underscore() derives names generically (no hoopR-style hardcoded rename map),
    # so KenPom's raw "Name" JSON key stays "name", not hoopR's renamed "player_name".
    assert dc["name"].to_list() == ["Cooper Flagg"]
    assert dc["pct_sf"].to_list() == [40]
    # player_id / FTA / FG2A / FG3A arrive as quoted JSON strings on the real site
    # (hoopR casts FTA/FG2A/FG3A explicitly with as.integer()) -- _cast_numerics must
    # run on this frame too, same as every HTML-table column, or these stay Utf8 while
    # everything else gets typed. No ID-column carve-out: _cast_numerics has never had
    # one (it treats every fully-numeric text column alike), so player_id casts too.
    assert dc["player_id"].to_list() == [123]
    assert dc["fta"].to_list() == [120]
    assert dc.schema["fta"] == pl.Int64


def test_depth_chart_table_absent_without_a_script_tag():
    assert _depth_chart_table(KENPOM_HTML) is None


def test_depth_chart_table_ignores_malformed_json():
    assert _depth_chart_table("<script>const players = [not json};</script>") is None


def test_depth_chart_table_empty_array_is_zero_row_not_none():
    df = _depth_chart_table("<script>const players = [];</script>")
    assert df is not None
    assert df.shape == (0, 0)


# --- credentials -------------------------------------------------------------


def test_credentials_missing_raises_with_instructions():
    with pytest.raises(RuntimeError, match="KENPOM_EMAIL"):
        resolve_credentials(KENPOM)


def test_credentials_from_hoopr_env_names(monkeypatch):
    monkeypatch.setenv("KP_USER", "r@example.com")
    monkeypatch.setenv("KP_PW", "secret")
    assert resolve_credentials(KENPOM) == ("r@example.com", "secret")


def test_explicit_credentials_beat_environment(monkeypatch):
    monkeypatch.setenv("KENPOM_EMAIL", "env@example.com")
    monkeypatch.setenv("KENPOM_PW", "envpw")
    assert resolve_credentials(KENPOM, "arg@example.com", "argpw") == ("arg@example.com", "argpw")


# --- proxy -------------------------------------------------------------------


def test_proxy_precedence(monkeypatch):
    assert resolve_proxy(KENPOM) is None
    monkeypatch.setenv("SDV_PY_PROXY", "http://global:1")
    assert resolve_proxy(KENPOM) == {"http": "http://global:1", "https": "http://global:1"}
    monkeypatch.setenv("SDV_PY_KENPOM_PROXY", "http://site:2")
    assert resolve_proxy(KENPOM)["https"] == "http://site:2"
    assert resolve_proxy(KENPOM, "http://arg:3")["https"] == "http://arg:3"


def test_proxy_dict_passes_through():
    supplied = {"https": "http://only-https:8080"}
    assert resolve_proxy(HERHOOPSTATS, supplied) == supplied


# --- login -------------------------------------------------------------------


def test_login_posts_to_the_form_action_and_binds_the_proxy():
    sess = FakeSession()
    out = login(KENPOM, "u@example.com", "pw", proxy="http://p:9", session=sess)
    assert out is sess
    assert sess.posted["url"] == "https://kenpom.com/handlers/login_handler.php"
    assert sess.posted["data"]["email"] == "u@example.com"
    assert sess.posted["data"]["submit"] == "Login"
    assert sess.proxies == {"http": "http://p:9", "https": "http://p:9"}


def test_login_echoes_the_django_csrf_token():
    sess = FakeSession()
    login(HERHOOPSTATS, "u@example.com", "pw", session=sess)
    assert sess.posted["data"]["csrfmiddlewaretoken"] == "TOK123"
    assert sess.posted["headers"]["Referer"] == HERHOOPSTATS.login_url


def test_rejected_login_raises_instead_of_scraping_the_logged_out_page():
    # A bad password on both sites returns HTTP 200 with the login form again.
    sess = FakeSession(post_body=LOGIN_FORM)
    with pytest.raises(RuntimeError, match="rejected the supplied credentials"):
        login(KENPOM, "u@example.com", "wrong", session=sess)


def test_session_is_cached_per_credentials(monkeypatch):
    monkeypatch.setenv("KENPOM_EMAIL", "u@example.com")
    monkeypatch.setenv("KENPOM_PW", "pw")
    created = []

    def _fake_session():
        sess = FakeSession()
        created.append(sess)
        return sess

    monkeypatch.setattr("sportsdataverse._subscription_http.requests.Session", _fake_session)
    first = login(KENPOM)
    second = login(KENPOM)
    assert first is second
    assert len(created) == 1  # the second call did not log in again


# --- A-L64: the session cache knows the password; concurrent misses log in once ---


def test_changed_password_logs_in_again(monkeypatch):
    created = []

    def _fake_session():
        created.append(FakeSession())
        return created[-1]

    monkeypatch.setattr("sportsdataverse._subscription_http.requests.Session", _fake_session)
    login(KENPOM, "u@example.com", "fake-old-pw")
    login(KENPOM, "u@example.com", "fake-new-pw")
    assert len(created) == 2  # the old password's session was not reused for the new one
    assert created[-1].posted["data"]["password"] == "fake-new-pw"
    from sportsdataverse import _subscription_http as sh

    assert "fake-new-pw" not in repr(list(sh._sessions))  # keyed on a digest, never the password


def test_concurrent_cache_misses_log_in_once(monkeypatch):
    import threading
    import time

    created = []

    class SlowLoginSession(FakeSession):
        def post(self, url, data=None, headers=None, **kwargs):
            time.sleep(0.2)  # a second thread arrives while this login is in flight
            return super().post(url, data=data, headers=headers, **kwargs)

    def _fake_session():
        created.append(SlowLoginSession())
        return created[-1]

    monkeypatch.setattr("sportsdataverse._subscription_http.requests.Session", _fake_session)
    got = []
    threads = [threading.Thread(target=lambda: got.append(login(KENPOM, "u@example.com", "fake-pw"))) for _ in range(3)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(created) == 1 and len(got) == 3 and all(s is got[0] for s in got)


# --- 4.4 / A-L64: the login round trip answers in the error vocabulary ------------


class _FailingSession(FakeSession):
    """The login form GET or the credentials POST fails."""

    def __init__(self, get_status: int = 200, post: "int | Exception" = 200) -> None:
        super().__init__()
        self._get_status = get_status
        self._post = post

    def get(self, url, **kwargs):
        return FakeResponse(LOGIN_FORM, self._get_status)

    def post(self, url, data=None, headers=None, **kwargs):
        if isinstance(self._post, Exception):
            raise self._post
        return FakeResponse("<html>Server Error</html>", self._post)


@pytest.fixture
def _no_retry_wait(monkeypatch):
    monkeypatch.setattr("sportsdataverse.dl_utils.time.sleep", lambda *a, **k: None)


def test_login_form_get_failure_is_asset_fetch_error(_no_retry_wait):
    from sportsdataverse.errors import AssetFetchError

    with pytest.raises(AssetFetchError, match="kenpom.com/index.php answered HTTP 503"):
        login(KENPOM, "u@example.com", "pw", session=_FailingSession(get_status=503), use_cache=False)


def test_login_post_failure_is_asset_fetch_error():
    from sportsdataverse.errors import AssetFetchError

    with pytest.raises(AssetFetchError, match="login_handler.php answered HTTP 500"):
        login(KENPOM, "u@example.com", "pw", session=_FailingSession(post=500), use_cache=False)


def test_login_post_dropped_connection_is_asset_fetch_error():
    from sportsdataverse.errors import AssetFetchError

    dropped = requests.ConnectionError("connection reset")
    with pytest.raises(AssetFetchError):
        login(KENPOM, "u@example.com", "pw", session=_FailingSession(post=dropped), use_cache=False)


def test_login_form_is_never_served_from_the_response_cache(monkeypatch):
    """R4.4-2: the login form's CSRF token belongs to the session that fetched it, so a cached form
    would make every re-login post a stale token. ``download`` caches only JSON bodies, so the HTML
    form is never stored; this pins that if the cache ever starts storing HTML."""
    import itertools

    import sportsdataverse.cache as cache

    tokens = itertools.count(1)

    class _TokenSession(FakeSession):
        def get(self, url, **kwargs):
            return FakeResponse(LOGIN_FORM.replace("TOK123", f"TOK{next(tokens)}"))

    before = cache.get_cache_mode()
    cache.set_cache_mode("memory")
    cache.clear_cache()
    try:
        first, second = _TokenSession(), _TokenSession()
        login(HERHOOPSTATS, "u@example.com", "fake-pw", session=first, use_cache=False)
        login(HERHOOPSTATS, "u@example.com", "fake-pw", session=second, use_cache=False)
    finally:
        cache.clear_cache()
        cache.set_cache_mode(before)
    assert first.posted["data"]["csrfmiddlewaretoken"] == "TOK1"
    assert second.posted["data"]["csrfmiddlewaretoken"] == "TOK2"  # its own form, not the cached one
