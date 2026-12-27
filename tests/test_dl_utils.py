from __future__ import annotations

import json
import types
from pathlib import Path
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime

import pytest
import requests

from sportsdataverse.dl_utils import _MAX_RETRY_AFTER, _parse_retry_after, _retry_delay, download, key_check
from sportsdataverse.errors import NoDataError, NoESPNDataError
from tests.conftest import skip_if_no_live


class TestRetryDelay:
    """Offline tests for the retry backoff helper (no network)."""

    def test_exponential_backoff_capped(self):
        # base=0.5: 0.5, 1, 2, 4, then capped at 4. jitter=False for the exact curve.
        assert _retry_delay(None, 0, jitter=False) == 0.5
        assert _retry_delay(None, 1, jitter=False) == 1.0
        assert _retry_delay(None, 3, jitter=False) == 4.0
        assert _retry_delay(None, 10, jitter=False) == 4.0  # capped

    def test_jitter_stays_within_half_to_full(self):
        # Default jitter spreads the exponential fallback over 50-100% of the
        # computed delay, so a thundering herd de-syncs. 50 draws stay in-band
        # and at least one differs from the deterministic value.
        vals = [_retry_delay(None, 3) for _ in range(50)]  # base curve = 4.0
        assert all(2.0 <= v <= 4.0 for v in vals)
        assert any(v != 4.0 for v in vals)

    def test_jitter_never_touches_retry_after(self):
        # The server-dictated Retry-After path is exact even with jitter on.
        resp = types.SimpleNamespace(headers={"Retry-After": "7"})
        assert all(_retry_delay(resp, 0) == 7.0 for _ in range(20))

    def test_honors_numeric_retry_after_header(self):
        resp = types.SimpleNamespace(headers={"Retry-After": "7"})
        assert _retry_delay(resp, 0) == 7.0  # server's ask beats the exponential 0.5

    def test_honors_long_retry_after_up_to_cap(self):
        # >16s legitimate waits are honored now (not clipped to the old cap*4).
        resp = types.SimpleNamespace(headers={"Retry-After": "45"})
        assert _retry_delay(resp, 0) == 45.0

    def test_retry_after_bounded_by_max(self):
        # An outsized value is clamped so a stray header can't park us for minutes.
        resp = types.SimpleNamespace(headers={"Retry-After": "100000"})
        assert _retry_delay(resp, 0) == _MAX_RETRY_AFTER

    def test_honors_http_date_retry_after(self):
        # RFC 7231 also allows an HTTP-date; we convert it to seconds-from-now.
        future = datetime.now(timezone.utc) + timedelta(seconds=30)
        resp = types.SimpleNamespace(headers={"Retry-After": format_datetime(future, usegmt=True)})
        delay = _retry_delay(resp, 0)
        assert 25 <= delay <= 30  # ~30s, with slack for elapsed test time

    def test_http_date_in_past_is_zero(self):
        past = datetime.now(timezone.utc) - timedelta(seconds=60)
        assert _parse_retry_after(format_datetime(past, usegmt=True)) == 0.0

    def test_negative_retry_after_is_clamped_to_zero(self):
        # RFC 7231 disallows negatives; clamp to 0 instead of returning -5.0,
        # which would crash time.sleep(-5.0) and take down the retry loop.
        resp = types.SimpleNamespace(headers={"Retry-After": "-5"})
        assert _retry_delay(resp, 0) == 0.0
        assert _parse_retry_after("-5") == 0.0

    def test_bad_retry_after_falls_back_to_backoff(self):
        resp = types.SimpleNamespace(headers={"Retry-After": "soon"})
        assert _retry_delay(resp, 2, jitter=False) == 2.0  # unparseable -> exponential


class TestDownload:
    # The three happy-path tests below assert a real HTTP 200 from a third-party host
    # (google.com / jsonplaceholder), so they are live tests and carry the live gate.
    # Everything else in this class is offline.

    # Tests that the function can download a valid URL with default parameters
    @skip_if_no_live
    def test_download_valid_url_default_params(self):
        url = "https://www.google.com"
        response = download(url)
        assert response.status_code == 200

    # Tests that the function can download a valid URL with custom parameters
    @skip_if_no_live
    def test_download_valid_url_custom_params(self):
        url = "https://jsonplaceholder.typicode.com/posts"
        params = {"userId": 1}
        response = download(url, params=params)
        assert response.status_code == 200

    # Tests that the function can download a valid URL with custom headers
    @skip_if_no_live
    def test_download_valid_url_custom_headers(self):
        url = "https://jsonplaceholder.typicode.com/posts"
        headers = {"User-Agent": "Mozilla/5.0"}
        response = download(url, headers=headers)
        assert response.status_code == 200

    # Tests that the function can download a valid URL with a proxy
    # def test_download_valid_url_with_proxy(self):
    #     url = "https://jsonplaceholder.typicode.com/posts"
    #     proxy = {"https": "https://localhost:8080"}
    #     response = download(url, proxy=proxy)
    #     assert response.status_code == 200

    # Tests that a request that outlives its timeout surfaces instead of hanging or retrying.
    def test_download_valid_url_with_short_timeout(self):
        # Deterministic, offline: the injected session raises the Timeout a 1 ms deadline produces.
        # This used to be a real request against jsonplaceholder with timeout=0.001, which raced
        # the network (a warm keep-alive could answer inside 1 ms) and flaked under machine load
        # in the offline suite. What the test owns is download()'s side of the contract: the
        # timeout reaches the session unchanged, and with num_retries=0 the Timeout propagates
        # after exactly one attempt.
        seen = []

        class _Session:
            def get(self, url, **kwargs):
                seen.append(kwargs.get("timeout"))
                raise requests.exceptions.Timeout(f"read timed out (timeout={kwargs.get('timeout')})")

        with pytest.raises(requests.exceptions.Timeout):
            download("https://jsonplaceholder.typicode.com/posts", timeout=0.001, num_retries=0, session=_Session())
        assert seen == [0.001]

    # Tests that the function handles an invalid URL
    def test_download_invalid_url(self):
        # Same `num_retries=0` rationale as above — DNS failures are
        # already immediate, but we want the test to assert the
        # exception bubbles up regardless of retry budget.
        url = "https://thisisnotavalidurl.com"
        with pytest.raises(requests.exceptions.RequestException):
            download(url, num_retries=0)

    def test_download_does_not_retry_404(self, monkeypatch):
        """A 404 (NoESPNDataError) is a definitive "no data" answer — download must
        NOT burn the retry budget on it. Exactly one HTTP attempt even when
        num_retries is large (offline; session.get is stubbed to a 404)."""
        calls = {"n": 0}

        def fake_get(self, url, **kwargs):
            calls["n"] += 1
            return types.SimpleNamespace(status_code=404, url=url, headers={})

        monkeypatch.setattr(requests.Session, "get", fake_get)
        with pytest.raises(NoESPNDataError):
            download("https://sports.core.api.espn.com/v2/_no_such_/roster", num_retries=15)
        assert calls["n"] == 1  # not 16

    def test_download_retries_transient_status_then_succeeds(self, monkeypatch):
        """A 503/429 comes back as a normal Response (requests doesn't raise on
        it) — download must retry the transient status and return the eventual
        200. Offline: session.get is stubbed and time.sleep is a no-op."""
        import sportsdataverse.cache as _cache

        monkeypatch.setattr(_cache, "get_cache_mode", lambda: "off")
        monkeypatch.setattr("sportsdataverse.dl_utils.time.sleep", lambda *a, **k: None)
        seq = [503, 503, 200]
        calls = {"n": 0}

        def fake_get(self, url, **kwargs):
            code = seq[calls["n"]]
            calls["n"] += 1
            return types.SimpleNamespace(status_code=code, url=url, reason="x", headers={}, json=lambda: {})

        monkeypatch.setattr(requests.Session, "get", fake_get)
        resp = download("https://site.api.espn.com/x", num_retries=5)
        assert resp.status_code == 200
        assert calls["n"] == 3  # 503, 503, 200

    def test_download_returns_last_response_when_retry_budget_exhausted(self, monkeypatch):
        """A persistent 429 must NOT raise — once the budget is spent, return the
        429 Response so callers can key on ``.status_code`` (backward-compatible
        with the pre-retry behavior of returning whatever came back)."""
        import sportsdataverse.cache as _cache

        monkeypatch.setattr(_cache, "get_cache_mode", lambda: "off")
        monkeypatch.setattr("sportsdataverse.dl_utils.time.sleep", lambda *a, **k: None)
        calls = {"n": 0}

        def fake_get(self, url, **kwargs):
            calls["n"] += 1
            return types.SimpleNamespace(
                status_code=429, url=url, reason="Too Many Requests", headers={}, json=lambda: {}
            )

        monkeypatch.setattr(requests.Session, "get", fake_get)
        resp = download("https://site.api.espn.com/y", num_retries=2)
        assert resp.status_code == 429
        assert calls["n"] == 3  # 1 initial + 2 retries

    def test_download_interleaved_conn_error_then_status_returns_response(self, monkeypatch):
        """A connection error on an early attempt sets ``last_exc``; if the FINAL
        attempt is a retryable status, the loop must still RETURN that response
        rather than fall through to ``raise last_exc`` and surface the stale
        connection exception. Regression for the interleaved conn-error + status
        retry path (status_budget == attempts-1)."""
        import sportsdataverse.cache as _cache

        monkeypatch.setattr(_cache, "get_cache_mode", lambda: "off")
        monkeypatch.setattr("sportsdataverse.dl_utils.time.sleep", lambda *a, **k: None)
        seq = ["boom", 503, 503]  # conn error, then persistent 503
        calls = {"n": 0}

        def fake_get(self, url, **kwargs):
            item = seq[calls["n"]]
            calls["n"] += 1
            if item == "boom":
                raise requests.exceptions.ConnectionError("boom")
            return types.SimpleNamespace(status_code=item, url=url, reason="x", headers={}, json=lambda: {})

        monkeypatch.setattr(requests.Session, "get", fake_get)
        resp = download("https://site.api.espn.com/w", num_retries=2)
        assert resp.status_code == 503  # returned, NOT raised as the stale ConnectionError
        assert calls["n"] == 3

    def test_download_does_not_retry_non_retryable_status(self, monkeypatch):
        """A 401 (not in the retry set) is a definitive answer — one attempt, no
        retry, even with a large budget."""
        import sportsdataverse.cache as _cache

        monkeypatch.setattr(_cache, "get_cache_mode", lambda: "off")
        calls = {"n": 0}

        def fake_get(self, url, **kwargs):
            calls["n"] += 1
            return types.SimpleNamespace(status_code=401, url=url, reason="Unauthorized", headers={}, json=lambda: {})

        monkeypatch.setattr(requests.Session, "get", fake_get)
        resp = download("https://site.api.espn.com/z", num_retries=5)
        assert resp.status_code == 401
        assert calls["n"] == 1

    def test_download_status_retries_capped_below_num_retries(self, monkeypatch):
        """A persistent 429 with a large connection budget (num_retries=15) is
        capped at _MAX_STATUS_RETRIES (4) status retries — 5 requests total, not
        16 — so we don't hammer a host already signaling back-off."""
        import sportsdataverse.cache as _cache

        monkeypatch.setattr(_cache, "get_cache_mode", lambda: "off")
        monkeypatch.setattr("sportsdataverse.dl_utils.time.sleep", lambda *a, **k: None)
        calls = {"n": 0}

        def fake_get(self, url, **kwargs):
            calls["n"] += 1
            return types.SimpleNamespace(
                status_code=429, url=url, reason="Too Many Requests", headers={}, json=lambda: {}
            )

        monkeypatch.setattr(requests.Session, "get", fake_get)
        resp = download("https://site.api.espn.com/capped", num_retries=15)
        assert resp.status_code == 429
        assert calls["n"] == 5  # 1 initial + 4 capped status retries

    def test_download_does_not_cache_non_2xx(self, monkeypatch):
        """A retryable status returned after the budget is spent must NOT be
        written to the cache; a 2xx still is."""
        import sportsdataverse.cache as _cache

        writes = []
        monkeypatch.setattr(_cache, "get_cache_mode", lambda: "memory")
        monkeypatch.setattr(_cache, "cache_get", lambda *a, **k: None)
        monkeypatch.setattr(_cache, "cache_set", lambda url, params, body, ttl=None: writes.append(url))
        monkeypatch.setattr("sportsdataverse.dl_utils.time.sleep", lambda *a, **k: None)

        def _resp(code):
            def fake_get(self, url, **kwargs):
                return types.SimpleNamespace(status_code=code, url=url, reason="x", headers={}, json=lambda: {})

            return fake_get

        monkeypatch.setattr(requests.Session, "get", _resp(503))
        download("https://site.api.espn.com/nocache", num_retries=1)
        assert writes == []  # 503 body never cached

        monkeypatch.setattr(requests.Session, "get", _resp(200))
        download("https://site.api.espn.com/docache", num_retries=1)
        assert writes == ["https://site.api.espn.com/docache"]  # 200 cached

    @pytest.mark.parametrize("kind, sent", [("data", "data"), ("json_body", "json")])
    def test_download_posts_a_body_and_never_caches_it(self, monkeypatch, kind, sent):
        """A ``data`` / ``json_body`` body makes the request a POST; the cache key has no body, so it is skipped."""
        import sportsdataverse.cache as _cache

        seen, writes = {}, []
        monkeypatch.setattr(_cache, "get_cache_mode", lambda: "memory")
        monkeypatch.setattr(_cache, "cache_get", lambda *a, **k: pytest.fail("a POST must not read the cache"))
        monkeypatch.setattr(_cache, "cache_set", lambda url, params, body, ttl=None: writes.append(url))

        def fake_post(self, url, **kwargs):
            seen.update(url=url, **kwargs)
            return types.SimpleNamespace(status_code=200, url=url, reason="OK", headers={}, json=lambda: {})

        monkeypatch.setattr(requests.Session, "get", lambda *a, **k: pytest.fail("a body request must POST"))
        monkeypatch.setattr(requests.Session, "post", fake_post)
        download("https://x.test/rows", params={"page": 2}, num_retries=0, **{kind: {"season": 2025}})
        assert seen[sent] == {"season": 2025} and seen["params"] == {"page": 2}
        assert writes == []


# ---------------------------------------------------------------------------
# Env-tunable retry budget
#
# The library defaults (15 retries / 30s) suit a scraper that must not lose a
# game, but they are wrong for a test suite: one unreachable host parks a single
# call for 15 x 30s plus backoff, which is how CI runs reached 60-100 minutes.
# These lock the contract that makes CI able to bound it WITHOUT changing what
# ordinary callers get.
# ---------------------------------------------------------------------------


def test_retry_budget_defaults_are_unchanged(monkeypatch):
    """No env set -> the historical 15 / 30 defaults, exactly as before."""
    from sportsdataverse import dl_utils as d

    monkeypatch.delenv(d._ENV_RETRIES, raising=False)
    monkeypatch.delenv(d._ENV_TIMEOUT, raising=False)
    assert d._env_int(d._ENV_RETRIES, d._DEFAULT_RETRIES) == 15
    assert d._env_int(d._ENV_TIMEOUT, d._DEFAULT_TIMEOUT) == 30


def test_retry_budget_env_override(monkeypatch):
    from sportsdataverse import dl_utils as d

    monkeypatch.setenv(d._ENV_RETRIES, "3")
    monkeypatch.setenv(d._ENV_TIMEOUT, "10")
    assert d._env_int(d._ENV_RETRIES, d._DEFAULT_RETRIES) == 3
    assert d._env_int(d._ENV_TIMEOUT, d._DEFAULT_TIMEOUT) == 10


@pytest.mark.parametrize("bad", ["", "abc", "0", "-5", "3.5"])
def test_malformed_env_falls_back_rather_than_raising(monkeypatch, bad):
    """A typo in an env var must not take the process down.

    This runs on EVERY request, so raising here would turn a harmless
    misconfiguration into a total outage. Non-positive values are ignored too --
    zero retries with a zero timeout would make every call fail instantly.
    """
    from sportsdataverse import dl_utils as d

    monkeypatch.setenv(d._ENV_RETRIES, bad)
    assert d._env_int(d._ENV_RETRIES, d._DEFAULT_RETRIES) == 15


def test_explicit_kwarg_beats_the_environment(monkeypatch):
    """An explicit ``num_retries=`` must win, or callers lose control in CI.

    ``cfb_fourth_down`` and ``ep_wp`` both pass ``num_retries=5`` deliberately;
    the env is a floor for callers that cannot pass kwargs, not an override of
    those that can.
    """
    from sportsdataverse import dl_utils as d

    seen = {}

    class _Resp:
        status_code = 200
        content = b"{}"
        url = "https://example.invalid/x"
        headers: dict = {}

        def json(self):
            return {}

    def fake_get(url, **kw):
        seen["timeout"] = kw.get("timeout")
        return _Resp()

    monkeypatch.setenv(d._ENV_TIMEOUT, "99")
    session = types.SimpleNamespace(get=fake_get)
    d.download("https://example.invalid/x", session=session, timeout=7)
    assert seen["timeout"] == 7, "explicit timeout kwarg was overridden by the environment"


def test_explicit_none_timeout_still_means_no_timeout(monkeypatch):
    """``timeout=None`` is meaningful to requests: wait forever.

    Defaulting the parameter to ``None`` would have silently reinterpreted that as
    "use 30s", changing behavior for anyone who passed it deliberately. A sentinel
    keeps "omitted" and "explicitly None" apart, so only the omitted case consults
    the environment.
    """
    from sportsdataverse import dl_utils as d

    seen = {}

    class _Resp:
        status_code = 200
        content = b"{}"
        url = "https://example.invalid/x"
        headers: dict = {}

        def json(self):
            return {}

    def fake_get(url, **kw):
        seen["timeout"] = kw.get("timeout", "absent")
        return _Resp()

    monkeypatch.setenv(d._ENV_TIMEOUT, "99")
    session = types.SimpleNamespace(get=fake_get)

    d.download("https://example.invalid/x", session=session, timeout=None)
    assert seen["timeout"] is None, "explicit None must reach requests as None (no timeout)"

    # omitted -> the environment applies
    d.download("https://example.invalid/x", session=session)
    assert seen["timeout"] == 99


def test_none_num_retries_is_treated_as_omitted(monkeypatch):
    """``num_retries=None`` resolves to the default instead of raising.

    Asymmetric with ``timeout`` on purpose: ``None`` has no "infinite retries"
    reading, and on main it reached ``int(None)`` and raised ``TypeError``. This
    only widens what is accepted.
    """
    from sportsdataverse import dl_utils as d

    class _Resp:
        status_code = 200
        content = b"{}"
        url = "https://example.invalid/x"
        headers: dict = {}

        def json(self):
            return {}

    session = types.SimpleNamespace(get=lambda url, **kw: _Resp())
    monkeypatch.setenv(d._ENV_RETRIES, "4")
    # would raise TypeError before this change
    assert d.download("https://example.invalid/x", session=session, num_retries=None) is not None


# --------------------------------------------------------------------------------------
# A-L19 / A-L30 / A-N11: what download() refuses to retry, and how long it may wait
# --------------------------------------------------------------------------------------


def _offline(monkeypatch, status: int, headers: dict | None = None):
    """Answer every ``session.get`` with ``status``; record the calls and every sleep."""
    import sportsdataverse.cache as _cache

    calls, sleeps = [], []
    monkeypatch.setattr(_cache, "get_cache_mode", lambda: "off")
    monkeypatch.setattr("sportsdataverse.dl_utils.time.sleep", sleeps.append)

    def fake_get(self, url, **kwargs):
        calls.append(url)
        return types.SimpleNamespace(status_code=status, url=url, reason="x", headers=headers or {}, json=lambda: {})

    monkeypatch.setattr(requests.Session, "get", fake_get)
    return calls, sleeps


@pytest.mark.parametrize(
    "host",
    ["api.nfl.com", "premium.pff.com", "comp.uefa.com", "kenpom.com", "herhoopstats.com", "www.fotmob.com"],
)
def test_a_403_from_a_permanent_403_host_is_not_retried(monkeypatch, host):
    calls, sleeps = _offline(monkeypatch, 403)
    assert download(f"https://{host}/x", num_retries=15).status_code == 403
    assert (len(calls), sleeps) == (1, [])  # was 5 calls and 4 backoffs


@pytest.mark.parametrize("status", [429, 503])
def test_a_permanent_403_host_still_retries_its_transient_statuses(monkeypatch, status):
    # R880-2: only the 403 is permanent there; a rate limit or a 5xx from api.nfl.com is retried.
    calls, sleeps = _offline(monkeypatch, status)
    assert download("https://api.nfl.com/x", num_retries=15).status_code == status
    assert len(calls) == 5 and len(sleeps) == 4


def test_a_403_from_espn_is_still_retried(monkeypatch):
    # ESPN Core v2 answers 403 under load: that one stays transient.
    calls, _ = _offline(monkeypatch, 403)
    download("https://sports.core.api.espn.com/v2/x", num_retries=15)
    assert len(calls) == 5


# --------------------------------------------------------------------------------------
# site.api.espn.com <-> site.web.api.espn.com: a 403 from one is tried on the other
# --------------------------------------------------------------------------------------

_SITE = "https://site.api.espn.com/apis/site/v2/sports/football/college-football/summary"
_WEB = "https://site.web.api.espn.com/apis/site/v2/sports/football/college-football/summary"


def _by_host(monkeypatch, statuses: dict[str, object], sent: list | None = None):
    """Answer ``session.get`` with ``statuses[host]`` (200 when absent; an exception is raised; a
    ``(status, body[, content_type])`` tuple sets the JSON body, which ``.json()`` raises when it is an
    exception); record
    each URL and sleep, and each request's keyword arguments in ``sent`` when given."""
    import sportsdataverse.cache as _cache
    from urllib.parse import urlsplit

    calls, sleeps = [], []
    monkeypatch.setattr(_cache, "get_cache_mode", lambda: "off")
    monkeypatch.setattr("sportsdataverse.dl_utils.time.sleep", sleeps.append)

    def fake_get(self, url, **kwargs):
        calls.append(url)
        if sent is not None:
            sent.append(kwargs)
        status = statuses.get(urlsplit(url).hostname, 200)
        if isinstance(status, Exception):
            raise status
        status, payload, ctype = (*status, "application/json")[:3] if isinstance(status, tuple) else (status, {}, "")

        def decode():
            if isinstance(payload, Exception):
                raise payload
            return payload

        headers = {"Content-Type": ctype} if ctype else {}
        return types.SimpleNamespace(status_code=status, url=url, reason="x", headers=headers, json=decode)

    monkeypatch.setattr(requests.Session, "get", fake_get)
    return calls, sleeps


def test_a_site_api_403_is_tried_once_on_site_web_api(monkeypatch):
    calls, sleeps = _by_host(monkeypatch, {"site.api.espn.com": 403})
    assert download(_SITE, num_retries=3).status_code == 200
    assert (calls, sleeps) == ([_SITE, _WEB], [])  # no wait, no retry against the block


@pytest.mark.parametrize(
    "league,event,fixture",
    [
        ("nba", "401585607", "summary_nba.json"),
        ("mens-college-basketball", "1", "error_404_body.json"),
    ],
)
def test_twin_only_caches_a_data_answer_under_the_original_url(monkeypatch, league, event, fixture):
    """A captured no-data envelope on the alternate host leaves the primary response intact."""
    primary = f"https://site.api.espn.com/apis/site/v2/sports/basketball/{league}/summary"
    alternate = primary.replace("site.api.", "site.web.api.")
    payload = (Path(__file__).parent / "fixtures/espn" / fixture).read_bytes()
    saved = []
    calls = []
    monkeypatch.setenv("SDV_PY_ESPN_PROXY", "0")
    monkeypatch.setattr("sportsdataverse.cache.get_cache_mode", lambda: "memory")
    monkeypatch.setattr("sportsdataverse.cache.cache_get", lambda *args, **kwargs: None)
    monkeypatch.setattr("sportsdataverse.cache.cache_set", lambda *args, **kwargs: saved.append((args, kwargs)))

    def get(self, url, **kwargs):
        calls.append(url)
        response = requests.Response()
        response.url = url
        response.status_code = 403 if url == primary else 200
        response._content = b"" if url == primary else payload
        return response

    monkeypatch.setattr(requests.Session, "get", get)
    params = {"event": event}
    result = download(primary, params=params, cache_ttl=60, num_retries=0)
    assert calls == [primary, alternate]
    if fixture == "error_404_body.json":
        assert (result.url, result.status_code, result.content) == (primary, 403, b"")
        assert not saved
    else:
        assert (result.url, result.status_code, result.content) == (alternate, 200, payload)
        assert saved == [((primary, params, json.loads(payload)), {"ttl": 60})]


def test_the_403_host_is_skipped_for_the_sticky_window_then_tried_again(monkeypatch):
    from sportsdataverse import dl_utils as d

    calls, _ = _by_host(monkeypatch, {"site.api.espn.com": 403})
    now = [1000.0]
    monkeypatch.setattr("sportsdataverse.dl_utils.time.monotonic", lambda: now[0])
    download(_SITE, num_retries=3)
    calls.clear()
    now[0] += d._ESPN_TWIN_TTL - 1
    download(_SITE, num_retries=3)
    assert calls == [_WEB]  # straight to the twin while site.api is marked
    calls.clear()
    now[0] += 2  # past the window
    download(_SITE, num_retries=3)
    assert calls == [_SITE, _WEB]  # site.api is tried again (and still 403s)


def test_the_swap_runs_in_reverse_and_keeps_scheme_path_and_query(monkeypatch):
    calls, _ = _by_host(monkeypatch, {"site.web.api.espn.com": 403})
    url = "http://site.web.api.espn.com/apis/v2/sports/basketball/nba/standings?season=2026"
    assert download(url, num_retries=0).status_code == 200  # num_retries=0 still gets the swap
    assert calls == [url, "http://site.api.espn.com/apis/v2/sports/basketball/nba/standings?season=2026"]


def test_a_403_from_the_twin_in_the_sticky_window_goes_back_to_the_primary(monkeypatch):
    from sportsdataverse import dl_utils as d

    statuses = {"site.api.espn.com": 403}
    calls, _ = _by_host(monkeypatch, statuses)
    download(_SITE, num_retries=3)  # marks site.api
    statuses.clear()
    statuses["site.web.api.espn.com"] = 403
    calls.clear()
    assert download(_SITE, num_retries=3).status_code == 200
    assert calls == [_WEB, _SITE]
    assert "site.api.espn.com" not in d._espn_403_until and "site.web.api.espn.com" in d._espn_403_until


def test_when_both_hosts_403_the_first_host_keeps_its_status_retries_and_nothing_is_marked(monkeypatch):
    from sportsdataverse import dl_utils as d

    calls, sleeps = _by_host(monkeypatch, {"site.api.espn.com": 403, "site.web.api.espn.com": 403})
    assert download(_SITE, num_retries=15).status_code == 403
    assert calls == [_SITE, _WEB] + [_SITE] * 4 and len(sleeps) == 4  # one swap, then the usual status retries
    assert d._espn_403_until == {}


@pytest.mark.parametrize("num_retries", [0, 3])
def test_a_twin_that_cannot_be_reached_leaves_the_call_as_it_was(monkeypatch, num_retries):
    from sportsdataverse import dl_utils as d

    down = requests.exceptions.ConnectionError("no route to host")
    calls, sleeps = _by_host(monkeypatch, {"site.api.espn.com": 403, "site.web.api.espn.com": down})
    # the first host's 403 comes back (not the twin's exception), after its usual status retries
    assert download(_SITE, num_retries=num_retries).status_code == 403
    assert calls == [_SITE, _WEB] + [_SITE] * min(num_retries, 4)
    assert d._espn_403_until == {}  # site.api is not skipped in favor of a host that never answered


@pytest.mark.parametrize("twin_status", [503, 404, 401])
def test_a_twin_that_answers_anything_but_2xx_leaves_the_call_as_it_was(monkeypatch, twin_status):
    from sportsdataverse import dl_utils as d

    calls, sleeps = _by_host(monkeypatch, {"site.api.espn.com": 403, "site.web.api.espn.com": twin_status})
    assert download(_SITE, num_retries=3).status_code == 403  # site.api's answer, as without the swap
    assert calls == [_SITE, _WEB] + [_SITE] * 3 and len(sleeps) == 3
    assert d._espn_403_until == {}


def test_a_twin_200_with_an_espn_error_body_leaves_the_call_as_it_was(monkeypatch):
    from sportsdataverse import dl_utils as d

    envelope = (200, {"code": 503, "message": "Service Unavailable"})
    calls, sleeps = _by_host(monkeypatch, {"site.api.espn.com": 403, "site.web.api.espn.com": envelope})
    assert download(_SITE, num_retries=3).status_code == 403
    assert calls == [_SITE, _WEB] + [_SITE] * 3 and len(sleeps) == 3
    assert d._espn_403_until == {}


def test_a_twin_200_that_is_not_json_leaves_the_call_as_it_was(monkeypatch):
    from sportsdataverse import dl_utils as d

    html = (200, ValueError("Expecting value: <html>maintenance</html>"))
    calls, sleeps = _by_host(monkeypatch, {"site.api.espn.com": 403, "site.web.api.espn.com": html})
    assert download(_SITE, num_retries=3).status_code == 403
    assert calls == [_SITE, _WEB] + [_SITE] * 3 and len(sleeps) == 3
    assert d._espn_403_until == {}


def test_a_binary_typed_twin_200_leaves_the_call_as_it_was(monkeypatch):
    from sportsdataverse import dl_utils as d

    # Bytes that would even decode as data: the Content-Type alone rules it out.
    binary = (200, {"events": []}, "application/octet-stream")
    calls, sleeps = _by_host(monkeypatch, {"site.api.espn.com": 403, "site.web.api.espn.com": binary})
    assert download(_SITE, num_retries=3).status_code == 403
    assert calls == [_SITE, _WEB] + [_SITE] * 3 and len(sleeps) == 3
    assert d._espn_403_until == {}


def test_a_403_is_tried_on_the_twin_even_when_the_caller_does_not_retry_403(monkeypatch):
    # The twin is another host, not a retry: a caller that drops 403 from retry_statuses (GoP's
    # share card, so a refused host is not asked three times) still gets the other edge.
    calls, sleeps = _by_host(monkeypatch, {"site.api.espn.com": 403})
    assert download(_SITE, num_retries=3, retry_statuses={429, 503}).status_code == 200
    assert (calls, sleeps) == ([_SITE, _WEB], [])


def test_a_twin_that_stops_answering_in_the_window_hands_the_call_back(monkeypatch):
    from sportsdataverse import dl_utils as d

    statuses: dict[str, object] = {"site.api.espn.com": 403}
    calls, _ = _by_host(monkeypatch, statuses)
    download(_SITE, num_retries=3)  # site.web.api answers: site.api is marked
    statuses.clear()
    statuses["site.web.api.espn.com"] = requests.exceptions.ConnectionError("no route to host")
    calls.clear()
    assert download(_SITE, num_retries=3).status_code == 200
    assert calls == [_WEB, _SITE]  # the caller's own host gets the remaining attempts
    assert d._espn_403_until == {}


def test_the_twin_gets_the_same_request(monkeypatch):
    sent: list = []
    calls, _ = _by_host(monkeypatch, {"site.api.espn.com": 403}, sent)
    download(_SITE, params={"season": 2026}, headers={"X-Test": "1"}, num_retries=0)
    assert calls == [_SITE, _WEB] and sent[0] == sent[1] and sent[0]["params"] == {"season": 2026}


@pytest.mark.parametrize("status", [429, 500, 503])
def test_a_non_403_error_from_site_api_is_retried_on_site_api_only(monkeypatch, status):
    calls, sleeps = _by_host(monkeypatch, {"site.api.espn.com": status})
    assert download(_SITE, num_retries=15).status_code == status
    assert calls == [_SITE] * 5 and len(sleeps) == 4


def test_the_swap_is_off_with_sdv_py_espn_twin_0(monkeypatch):
    calls, _ = _by_host(monkeypatch, {"site.api.espn.com": 403})
    monkeypatch.setenv("SDV_PY_ESPN_TWIN", "0")
    assert download(_SITE, num_retries=15).status_code == 403
    assert calls == [_SITE] * 5


@pytest.mark.parametrize(
    "url", ["https://sports.core.api.espn.com/v2/x", "https://cdn.espn.com/core/x", "https://site.api.espn.com:8443/x"]
)
def test_other_hosts_have_no_twin(monkeypatch, url):
    calls, _ = _by_host(monkeypatch, {"sports.core.api.espn.com": 403, "cdn.espn.com": 403, "site.api.espn.com": 403})
    download(url, num_retries=0)
    assert calls == [url]


def test_a_malformed_url_raises_without_a_retry(monkeypatch):
    sleeps = []
    monkeypatch.setattr("sportsdataverse.dl_utils.time.sleep", sleeps.append)
    with pytest.raises(requests.exceptions.MissingSchema):
        download("not-a-url", num_retries=15)
    assert sleeps == []  # was 15 backoffs, about 50 s


@pytest.mark.parametrize("value", [float("nan"), datetime(2025, 1, 1)])
def test_an_unencodable_json_body_is_a_value_error_without_a_retry(monkeypatch, value):
    # requests raises InvalidJSONError (an OSError) for a NaN body and json a TypeError for a date;
    # both were retried ~16 times with backoff, then reported as a failed fetch / TypeError.
    sleeps, calls = [], []
    monkeypatch.setattr("sportsdataverse.dl_utils.time.sleep", sleeps.append)
    real_post = requests.Session.post
    monkeypatch.setattr(requests.Session, "post", lambda self, *a, **k: (calls.append(1), real_post(self, *a, **k))[1])
    with pytest.raises(ValueError, match="not valid JSON"):
        download("https://example.invalid/x", json_body={"x": value}, num_retries=15)
    assert (len(calls), sleeps) == (1, [])


def test_retry_after_waits_share_one_budget_and_long_waits_log(monkeypatch, caplog):
    from sportsdataverse import dl_utils as d

    calls, sleeps = _offline(monkeypatch, 429, {"Retry-After": "120"})
    with caplog.at_level("WARNING", logger="sdv.dl_utils"):
        assert download("https://site.api.espn.com/x", num_retries=15).status_code == 429
    # four honored 120 s waits (8 minutes) before; now the second would cross the budget
    assert sleeps == [120.0] and sum(sleeps) <= d._MAX_TOTAL_RETRY_WAIT and len(calls) == 2
    assert "waiting 120s before retrying" in caplog.text


def test_max_wait_env_shrinks_the_retry_wait_budget(monkeypatch):
    """SDV_PY_HTTP_MAX_WAIT: a request-serving caller makes a throttled host fail fast instead of
    sleeping out a 120 s Retry-After."""
    monkeypatch.setenv("SDV_PY_HTTP_MAX_WAIT", "10")
    calls, sleeps = _offline(monkeypatch, 429, {"Retry-After": "120"})
    assert download("https://site.api.espn.com/x", num_retries=15).status_code == 429
    assert sleeps == [] and len(calls) == 1


@pytest.mark.parametrize("fixture", ["athlete_bio_nba.json", "error_404_body.json"])
def test_zero_wait_retry_preserves_the_final_espn_answer(monkeypatch, fixture):
    """Zero seconds is an immediate retry, even when no wait budget remains."""
    payload = (Path(__file__).parent / "fixtures/espn" / fixture).read_bytes()
    waits = []
    monkeypatch.setenv("SDV_PY_HTTP_MAX_WAIT", "0")
    monkeypatch.setattr("sportsdataverse.cache.get_cache_mode", lambda: "off")
    monkeypatch.setattr("sportsdataverse.dl_utils.time.sleep", waits.append)
    url = "https://site.api.espn.com/x"
    calls = []

    def get(self, url, **kwargs):
        calls.append(url)
        response = requests.Response()
        response.url = url
        response.status_code = 429 if len(calls) == 1 else 200
        response.headers["Retry-After"] = "0"
        response._content = b"" if len(calls) == 1 else payload
        return response

    monkeypatch.setattr(requests.Session, "get", get)
    if fixture == "error_404_body.json":
        with pytest.raises(NoDataError):
            download(url, num_retries=2)
    else:
        assert download(url, num_retries=2).content == payload
    assert calls == [url, url]
    assert waits == [0.0]


def test_a_connection_error_does_not_reuse_the_previous_retry_after(monkeypatch):
    """After a 429 with Retry-After: 120, a connection error backs off normally (it re-read the stale
    header, proposed 120 s again, crossed the wait budget and gave up with retries left)."""
    import sportsdataverse.cache as _cache

    monkeypatch.setattr(_cache, "get_cache_mode", lambda: "off")
    sleeps = []
    monkeypatch.setattr("sportsdataverse.dl_utils.time.sleep", sleeps.append)
    answers = [
        types.SimpleNamespace(status_code=429, url="u", reason="x", headers={"Retry-After": "120"}, json=lambda: {}),
        requests.exceptions.ConnectionError("reset"),
        types.SimpleNamespace(status_code=200, url="u", reason="OK", headers={}, json=lambda: {}),
    ]

    def fake_get(self, url, **kwargs):
        out = answers.pop(0)
        if isinstance(out, Exception):
            raise out
        return out

    monkeypatch.setattr(requests.Session, "get", fake_get)
    assert download("https://site.api.espn.com/x", num_retries=15).status_code == 200
    assert sleeps[0] == 120.0 and len(sleeps) == 2 and sleeps[1] <= 4.0 and answers == []


def test_download_without_a_logger_adds_no_handler():
    """The module logger gets its NullHandler once, at import; a ``download()`` made without a
    logger used to add another on every call (C-NF-9)."""
    import logging

    from sportsdataverse.dl_utils import init_request_settings

    log = logging.getLogger("sdv.dl_utils")
    before = len(log.handlers)
    for _ in range(3):
        _, _, got = init_request_settings(None, None, None)
    assert got is log
    assert len(log.handlers) == before


# --------------------------------------------------------------------------------------
# both Site API hosts refuse: ProxyBonanza, then Decodo (SDV_PY_ESPN_PROXY=1)
# --------------------------------------------------------------------------------------

_PB = "http://pbuser:pbpass@10.0.0.1:8080"
_DECODO_PW = "decodo-secret-pw"


def _proxied(monkeypatch, answers: dict[str, int], chain_on: bool = True):
    """Direct answers ``answers["direct"]`` (403 when absent); through a proxy the leg's status is
    ``answers[leg]`` (200 when absent), and ``"raise"`` raises ``ProxyError`` as requests does for a dead
    HTTPS proxy (Decodo's 407 included). Returns the ``(url, leg)`` of every request."""
    import sportsdataverse.cache as _cache
    from sportsdataverse import dl_utils as d

    monkeypatch.setattr(_cache, "get_cache_mode", lambda: "off")
    monkeypatch.setattr("sportsdataverse.dl_utils.time.sleep", lambda s: None)
    monkeypatch.setattr(d, "_pb_pool", [_PB])
    for name, value in (("PROXY_KEY", "k"), ("PROXY_PKG", "p"), ("DECODO_USER_NAME", "user-x")):
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("DECODO_PASSWORD", _DECODO_PW)
    if chain_on:
        monkeypatch.setenv("SDV_PY_ESPN_PROXY", "1")
    else:
        monkeypatch.delenv("SDV_PY_ESPN_PROXY", raising=False)
    calls = []

    def fake_get(self, url, proxies=None, **kwargs):
        p = (proxies or {}).get("https")
        leg = "direct" if not p else "proxybonanza" if p == _PB else "decodo" if "decodo.com" in p else p
        calls.append((url, leg))
        status = answers.get(leg, 403 if leg == "direct" else 200)
        if status == "raise":
            raise requests.exceptions.ProxyError("Unable to connect to proxy")
        return types.SimpleNamespace(
            status_code=status, url=url, reason="x", headers={"Content-Type": "application/json"}, json=lambda: {}
        )

    monkeypatch.setattr(requests.Session, "get", fake_get)
    return calls


def test_both_hosts_refusing_is_answered_via_proxybonanza(monkeypatch, caplog):
    calls = _proxied(monkeypatch, {})
    with caplog.at_level("WARNING"):
        assert download(_SITE, num_retries=3).status_code == 200
    assert calls == [(_SITE, "direct"), (_WEB, "direct"), (_SITE, "proxybonanza")]
    assert "pbpass" not in caplog.text and _DECODO_PW not in caplog.text


def test_proxybonanza_refusing_falls_to_decodo_with_the_env_credentials(monkeypatch):
    calls = _proxied(monkeypatch, {"proxybonanza": 403})
    assert download(_SITE, num_retries=0).status_code == 200
    assert calls[-2:] == [(_SITE, "proxybonanza"), (_SITE, "decodo")]


def test_decodo_url_carries_the_quoted_env_credentials(monkeypatch):
    from sportsdataverse import dl_utils as d

    monkeypatch.setenv("SDV_PY_ESPN_PROXY", "1")
    for name in ("PROXY_KEY", "PROXY_PKG", "SDV_PY_PROXYBONANZA_KEY", "SDV_PY_PROXYBONANZA_PKG", "DECODO_ENDPOINT"):
        monkeypatch.delenv(name, raising=False)  # a developer's own env must not reach a live pool API
    monkeypatch.setenv("DECODO_USER_NAME", "user-x")
    monkeypatch.setenv("DECODO_PASSWORD", "p@ss:w/rd")
    import logging

    assert d._espn_proxy_legs(logging.getLogger("t")) == [
        ("decodo", "http://user-x:p%40ss%3Aw%2Frd@us.decodo.com:10001")
    ]


def test_every_leg_refusing_returns_the_403_after_one_pass(monkeypatch):
    calls = _proxied(monkeypatch, {"proxybonanza": 403, "decodo": "raise"})
    assert download(_SITE, num_retries=3).status_code == 403
    assert [leg for _, leg in calls].count("decodo") == 1  # once per call, not once per retry


def test_the_chain_is_off_without_sdv_py_espn_proxy(monkeypatch):
    calls = _proxied(monkeypatch, {}, chain_on=False)
    assert download(_SITE, num_retries=0).status_code == 403
    assert {leg for _, leg in calls} == {"direct"}


def test_the_answering_leg_is_used_first_for_the_window(monkeypatch):
    from sportsdataverse import dl_utils as d

    calls = _proxied(monkeypatch, {"proxybonanza": 403})
    now = [1000.0]
    monkeypatch.setattr("sportsdataverse.dl_utils.time.monotonic", lambda: now[0])
    download(_SITE, num_retries=0)
    calls.clear()
    download(_SITE, num_retries=0)
    assert calls == [(_SITE, "decodo")]  # straight through the leg that answered
    calls.clear()
    now[0] += d._ESPN_TWIN_TTL + 1
    download(_SITE, num_retries=0)
    assert calls[0] == (_SITE, "direct")  # the window over, direct is tried again


def test_a_callers_own_proxy_never_enters_the_chain(monkeypatch):
    from sportsdataverse import dl_utils as d

    calls = _proxied(monkeypatch, {"http://mine:1": 403})
    mine = {"https": "http://mine:1"}
    assert download(_SITE, num_retries=0, proxy=mine).status_code == 403
    assert {leg for _, leg in calls} == {"http://mine:1"}
    assert d._espn_proxy_until == {}


def test_a_404_through_a_leg_is_no_data_and_no_further_leg_is_paid(monkeypatch):
    calls = _proxied(monkeypatch, {"proxybonanza": 404})
    with pytest.raises(NoDataError):
        download(_SITE, num_retries=3)
    assert "decodo" not in {leg for _, leg in calls}


def test_a_twin_url_with_a_port_is_not_sent_through_the_proxies(monkeypatch):
    calls = _proxied(monkeypatch, {})
    download("https://site.api.espn.com:8443/x", num_retries=0)
    assert {leg for _, leg in calls} == {"direct"}


def test_core_v2_403_is_not_sent_through_the_proxies(monkeypatch):
    calls = _proxied(monkeypatch, {})
    download("https://sports.core.api.espn.com/v2/x", num_retries=0)
    assert {leg for _, leg in calls} == {"direct"}


def test_the_ncaa_pool_names_win_over_the_renviron_ones(monkeypatch):
    import logging

    from sportsdataverse import dl_utils as d

    seen = []
    monkeypatch.setattr(
        "sportsdataverse.mbb.mbb_ncaa_fetch.load_proxybonanza_pool",
        lambda k, p, transport=None: seen.append((k, p, transport)) or [_PB],
    )
    monkeypatch.setenv("SDV_PY_ESPN_PROXY", "1")
    for name, value in (("SDV_PY_PROXYBONANZA_KEY", "a"), ("SDV_PY_PROXYBONANZA_PKG", "b"), ("PROXY_KEY", "x")):
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("PROXY_PKG", "y")
    monkeypatch.delenv("DECODO_USER_NAME", raising=False)
    assert d._espn_proxy_legs(logging.getLogger("t")) == [("proxybonanza", _PB)]
    # resolved once, with the SDV_PY_ names, over requests (curl_cffi is an extra the scrapers lack)
    assert seen == [("a", "b", d._pb_transport)]
    d._espn_proxy_legs(logging.getLogger("t"))
    assert len(seen) == 1


def test_a_sticky_leg_that_dies_is_dropped_and_the_call_goes_direct(monkeypatch):
    from sportsdataverse import dl_utils as d

    answers = {"proxybonanza": 403}
    calls = _proxied(monkeypatch, answers)
    download(_SITE, num_retries=1)  # pins decodo
    answers.update(decodo="raise", direct=200)  # decodo out of quota; the block lifted
    calls.clear()
    assert download(_SITE, num_retries=1).status_code == 200
    assert calls == [(_SITE, "decodo"), (_SITE, "direct")]
    assert d._espn_proxy_until == {}


def test_a_sticky_leg_answering_403_does_not_carry_the_retries(monkeypatch):
    answers = {"proxybonanza": 403}
    calls = _proxied(monkeypatch, answers)
    download(_SITE, num_retries=1)  # pins decodo
    answers.update(decodo=403, direct=200)  # decodo's IP now refused; the direct block lifted
    calls.clear()
    assert download(_SITE, num_retries=1).status_code == 200
    assert calls[-1] == (_SITE, "direct")


@pytest.mark.parametrize("bad", [503, 429])
def test_a_sticky_leg_that_stops_answering_with_data_is_dropped_for_direct(monkeypatch, bad):
    from sportsdataverse import dl_utils as d

    answers = {"proxybonanza": 403}
    calls = _proxied(monkeypatch, answers)
    download(_SITE, num_retries=2)  # pins decodo
    answers.update(decodo=bad, direct=200)
    calls.clear()
    assert download(_SITE, num_retries=2).status_code == 200
    assert calls == [(_SITE, "decodo"), (_SITE, "direct")]
    assert d._espn_proxy_until == {}


def test_a_url_with_a_port_never_reuses_a_sticky_leg(monkeypatch):
    calls = _proxied(monkeypatch, {"proxybonanza": 403})
    download(_SITE, num_retries=0)  # pins decodo
    calls.clear()
    download("https://site.api.espn.com:8443/x", num_retries=0)
    assert {leg for _, leg in calls} == {"direct"}


@pytest.mark.parametrize("first", [RuntimeError("blip"), []], ids=["raises", "empty-package"])
def test_a_failed_pool_lookup_is_tried_again_after_the_window(monkeypatch, first):
    import logging

    from sportsdataverse import dl_utils as d

    results = [first, [_PB]]

    def loader(k, p, transport=None):
        r = results.pop(0)
        if isinstance(r, Exception):
            raise r
        return r

    monkeypatch.setattr("sportsdataverse.mbb.mbb_ncaa_fetch.load_proxybonanza_pool", loader)
    now = [1000.0]
    monkeypatch.setattr("sportsdataverse.dl_utils.time.monotonic", lambda: now[0])
    monkeypatch.setattr(d, "_pb_retry_at", 0.0)
    for name in ("SDV_PY_ESPN_PROXY", "PROXY_KEY", "PROXY_PKG"):
        monkeypatch.setenv(name, "1")
    monkeypatch.delenv("DECODO_USER_NAME", raising=False)
    log = logging.getLogger("t")
    assert d._espn_proxy_legs(log) == []  # the blip
    assert d._espn_proxy_legs(log) == [] and results  # inside the window: not asked again
    now[0] += d._ESPN_TWIN_TTL
    assert d._espn_proxy_legs(log) == [("proxybonanza", _PB)]


def test_the_off_switch_also_stops_a_sticky_leg(monkeypatch):
    calls = _proxied(monkeypatch, {"proxybonanza": 403})
    download(_SITE, num_retries=0)  # pins decodo
    monkeypatch.delenv("SDV_PY_ESPN_PROXY")
    calls.clear()
    download(_SITE, num_retries=0)
    assert {leg for _, leg in calls} == {"direct"}


def test_missing_keys_have_independent_array_fallbacks() -> None:
    capture = Path(__file__).parent / "fixtures/espn/athlete_bio_nba.json"
    payload = json.loads(capture.read_text(encoding="utf8"))
    first = key_check(payload, "boxscore")
    first.setflags(write=False)
    assert key_check(payload, "boxscore").flags.writeable
    assert key_check(payload, "boxscore", None) is None
    assert key_check(payload, "boxscore", first) is first


@pytest.mark.parametrize("error_type", [AttributeError, RuntimeError, KeyError])
def test_transport_defect_is_not_retried(monkeypatch, error_type):
    calls = []

    def broken(self, url, **kwargs):
        calls.append(url)
        raise error_type("provider adapter failed")

    monkeypatch.setattr(requests.Session, "get", broken)
    monkeypatch.setattr("sportsdataverse.dl_utils._wait", lambda *args: pytest.fail("unexpected retry"))
    with pytest.raises(error_type, match="provider adapter failed"):
        download("https://site.api.espn.com/apis/site/v2/sports/basketball/wnba/teams", num_retries=3)
    assert len(calls) == 1


def test_adapter_error_on_twin_propagates_without_replaying_primary(monkeypatch):
    calls, sleeps = _by_host(
        monkeypatch, {"site.api.espn.com": 403, "site.web.api.espn.com": AttributeError("adapter error")}
    )
    with pytest.raises(AttributeError, match="adapter error"):
        download(_SITE, num_retries=3)
    assert (calls, sleeps) == ([_SITE, _WEB], [])
