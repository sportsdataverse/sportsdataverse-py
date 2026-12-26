"""``SDV_PY_PROXY`` in the shared basketball session, against a stand-in proxy on this machine.

Every target host ends in ``.invalid`` and so never resolves: an answer can only have come through the proxy.
"""

from __future__ import annotations

import logging
import threading
import traceback
import types
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import requests

from sportsdataverse import cache, dl_utils
from sportsdataverse._proxy_connect import ProxyHostAdapter
from sportsdataverse.basketball import basketball_runtime as rt
from sportsdataverse.basketball.aba import aba_runtime as aba
from sportsdataverse.basketball.cba import cba_runtime as cba
from sportsdataverse.basketball.dbl import sportality_runtime as dbl
from sportsdataverse.basketball.euroleague import euroleague_runtime as euroleague
from sportsdataverse.basketball.fiba_hub import fiba_runtime as fiba
from sportsdataverse.basketball.genius import genius_runtime as genius
from sportsdataverse.basketball.lba import lba_runtime as lba
from sportsdataverse.basketball.plg import pleague_runtime as plg
from sportsdataverse.basketball.proa import proa_runtime as proa
from sportsdataverse.basketball.scb import scb_runtime as scb
from sportsdataverse.basketball.tbf import tbf_runtime as tbf
from sportsdataverse.basketball.unrivaled import unrivaled_runtime as unrivaled
from sportsdataverse.basketball.wjbl import wjbl_runtime as wjbl
from sportsdataverse.errors import AssetFetchError, NoDataError

URL = "http://league.invalid/api/games"
LOGIN = "someuser:s3cretpw"
SESSIONS = {
    "shared": rt.SESSION,
    "no_redirect": rt.NOREDIRECT_SESSION,
    "aba": aba.SESSION,
    "euroleague": euroleague.SESSION,
    "lba": lba.SESSION,
    "proa": proa.SESSION,
    "tbf": tbf.SESSION,
}


class StandInProxy:
    """A local HTTP proxy that answers every request itself and records it."""

    def __init__(self, status: int = 200, body: bytes = b'{"ok": true}', headers: tuple = ()) -> None:
        self.seen: list = []
        proxy = self

        class Handler(BaseHTTPRequestHandler):
            def _answer(self) -> None:
                proxy.seen.append((self.command, self.path, dict(self.headers)))
                self.send_response(status)
                self.send_header("Content-Length", str(len(body)))
                for header in headers:
                    self.send_header(*header)
                self.end_headers()
                self.wfile.write(body)

            do_GET = do_CONNECT = _answer

            def log_message(self, *args: object) -> None:
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        self.url = f"http://{LOGIN}@127.0.0.1:{self.port}"
        threading.Thread(target=self.server.serve_forever, args=(0.01,), daemon=True).start()


@pytest.fixture
def proxy(monkeypatch):
    """Start stand-in proxies; waits and retry delays are skipped and no other proxy variable is set."""
    for name in ("SDV_PY_PROXY", "GENIUS_PROXY", "CBA_PROXY", "CBA_DIRECT", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.lower(), raising=False)
    monkeypatch.setattr(rt, "_polite_wait", lambda *a, **k: None)
    monkeypatch.setattr(dl_utils, "_retry_delay", lambda *a, **k: 0.0)
    monkeypatch.setattr(plg, "time", types.SimpleNamespace(sleep=lambda s: None))
    monkeypatch.setattr(fiba, "time", types.SimpleNamespace(sleep=lambda s: None))
    started: list = []

    def start(**kwargs):
        started.append(StandInProxy(**kwargs))
        return started[-1]

    yield start
    for p in started:
        p.server.shutdown()
        p.server.server_close()


@pytest.mark.parametrize("name", sorted(SESSIONS))
def test_every_session_sends_through_sdv_py_proxy(name, proxy, monkeypatch):
    p = proxy()
    monkeypatch.setenv("SDV_PY_PROXY", p.url)
    assert SESSIONS[name].get(URL, timeout=10).json() == {"ok": True}
    ((method, target, headers),) = p.seen
    assert (method, target) == ("GET", URL) and headers["Proxy-Authorization"].startswith("Basic ")


@pytest.mark.parametrize("name", sorted(SESSIONS))
def test_every_session_has_the_connect_host_fix(name):
    assert isinstance(SESSIONS[name].get_adapter("https://league.invalid/"), ProxyHostAdapter)


@pytest.mark.parametrize("value", [None, "", "  "])
def test_without_the_variable_a_request_is_what_it_was(value, proxy, monkeypatch):
    if value is not None:
        monkeypatch.setenv("SDV_PY_PROXY", value)
    seen: list = []

    def fake(self, method, url, *args, **kwargs):
        seen.append(kwargs)
        raise requests.ConnectionError("the transport's own text")

    monkeypatch.setattr(requests.Session, "request", fake)
    with pytest.raises(requests.ConnectionError, match="the transport's own text"):
        rt.SESSION.get(URL, timeout=10)
    assert "proxies" not in seen[0]


def test_genius_proxy_and_cba_proxy_win_over_the_shared_one(proxy, monkeypatch):
    shared, own = proxy(), proxy()
    monkeypatch.setenv("SDV_PY_PROXY", shared.url)
    monkeypatch.setattr(cba, "API", "http://cba.invalid")
    monkeypatch.setattr(cba, "decrypt_body", lambda text, key: {})
    for env, fetch in (("GENIUS_PROXY", lambda: genius._fetch(URL, None)), ("CBA_PROXY", lambda: cba._fetch("x", {}))):
        shared.seen.clear()
        own.seen.clear()
        fetch()
        assert (len(shared.seen), len(own.seen)) == (1, 0), env  # its own variable is not set yet
        monkeypatch.setenv(env, own.url)
        fetch()
        assert (len(shared.seen), len(own.seen)) == (1, 1), env


@pytest.mark.parametrize("name", sorted(SESSIONS))
def test_an_empty_mapping_goes_direct(name, proxy, monkeypatch):
    p = proxy()
    monkeypatch.setenv("SDV_PY_PROXY", p.url)
    with pytest.raises(requests.ConnectionError):  # the host never resolves, so only the proxy could have answered
        SESSIONS[name].get(URL, timeout=10, proxies={})
    assert p.seen == []


@pytest.mark.parametrize("name", sorted(SESSIONS))
def test_direct_ignores_the_standard_proxy_variables(name, proxy, monkeypatch):
    p = proxy()
    for env in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
        monkeypatch.setenv(env, p.url)
    SESSIONS[name].get(URL, timeout=10)
    assert len(p.seen) == 1  # without the argument requests uses them, as before
    for url in (URL, URL.replace("http:", "https:")):
        with pytest.raises(requests.ConnectionError):
            SESSIONS[name].get(url, timeout=10, proxies={})
    assert len(p.seen) == 1


def test_an_empty_proxy_on_a_wrapper_goes_direct(proxy, monkeypatch):
    p = proxy()
    monkeypatch.setenv("SDV_PY_PROXY", p.url)
    for get in (rt._get, euroleague._get):
        with pytest.raises(AssetFetchError, match="ConnectionError"):
            get(URL, proxy={}, num_retries=0)
    monkeypatch.setattr(wjbl, "BASE", "http://wjbl.invalid")
    monkeypatch.setattr(wjbl, "_route", lambda url: "standings")
    with pytest.raises(AssetFetchError, match="ConnectionError"):
        wjbl._get(URL, {"season": 2026}, proxy={})  # its league lookup comes first, and takes the same way
    assert p.seen == []


def _first_lookup_only(monkeypatch) -> dict:
    """Each getter whose first request is a lookup, pointed at hosts that never resolve and with its caches empty."""
    monkeypatch.setattr(fiba, "HOST_GDAP", "gdap.invalid")
    monkeypatch.setattr(fiba, "KEY_PAGE", "http://fiba.invalid/en")
    monkeypatch.setattr(fiba, "GDAP_URL", "http://gdap.invalid/hapi")
    monkeypatch.setattr(fiba, "_codes", {})
    monkeypatch.setattr(scb, "KEY_PAGE", "http://bbl.invalid/")
    monkeypatch.setattr(scb, "_secrets", {})
    monkeypatch.setattr(dbl, "BASE", "http://dbl.invalid")
    monkeypatch.setattr(tbf, "API", "http://tbf.invalid")
    monkeypatch.setattr(tbf, "_PREFIX", {})
    for cached in (fiba._api_key, fiba._competition_family, dbl._directory):
        cached.cache_clear()
    return {
        "fiba": lambda **kw: fiba._get("http://gdap.invalid/hapi/getgdapgamebyid", {"gdapGameId": 1}, **kw),
        "fiba_page": lambda **kw: fiba._get("https://www.fiba.basketball/en/games/1", {"comp": 2}, **kw),
        "scb": lambda **kw: scb._get("http://api.invalid/seasons", {}, **kw),
        "dbl": lambda **kw: dbl._get("http://dbl.invalid/statistics-v2/stats-info/x", {"season": 2026}, **kw),
        "tbf": lambda **kw: tbf._get(
            f"https://{tbf.HOST}{tbf.BASE}/League/get-standings-table", {"competition": "bsl", "season": 2026}, **kw
        ),
        "unrivaled": lambda **kw: unrivaled._get("http://unrivaled.invalid/schedule", {}, **kw),
    }


@pytest.mark.parametrize("name", ["dbl", "fiba", "fiba_page", "scb", "tbf", "unrivaled"])
def test_a_calls_own_proxy_covers_its_first_lookup(name, proxy, monkeypatch):
    shared, own = proxy(), proxy()
    monkeypatch.setenv("SDV_PY_PROXY", shared.url)
    get = _first_lookup_only(monkeypatch)[name]
    for given, seen in (({}, None), ({"http": own.url, "https": own.url}, own), (None, shared)):
        _first_lookup_only(monkeypatch)
        shared.seen.clear()
        own.seen.clear()
        with pytest.raises((AssetFetchError, NoDataError)):  # the stand-in's answer is not the league's
            get(proxy=given)
        assert [p for p in (shared, own) if p.seen] == ([seen] if seen else []), given
        assert rt._call_proxies.get() is None


CHROME = {
    "plg": lambda url: plg._fetch(url),
    "fiba_page": lambda url: fiba._fetch_page(url, {}),
}


@pytest.mark.parametrize("name", sorted(CHROME))
def test_the_chrome_readers_send_through_sdv_py_proxy(name, proxy, monkeypatch):
    pytest.importorskip("curl_cffi")
    p = proxy()
    monkeypatch.setenv("SDV_PY_PROXY", p.url)
    assert CHROME[name](URL).json() == {"ok": True}
    ((method, target, headers),) = p.seen
    assert (method, target) == ("GET", URL) and headers["Proxy-Authorization"].startswith("Basic ")


@pytest.mark.parametrize("name", sorted(CHROME))
@pytest.mark.parametrize("scheme", ["http", "https"])
def test_the_chrome_readers_go_direct_for_an_empty_mapping(name, scheme, proxy, monkeypatch):
    pytest.importorskip("curl_cffi")
    p = proxy()
    for env in ("SDV_PY_PROXY", "http_proxy", "https_proxy", "ALL_PROXY"):
        monkeypatch.setenv(env, p.url)
    with pytest.raises(AssetFetchError, match="after . attempts"):  # the host never resolves
        rt._one_proxy(lambda proxy: CHROME[name](URL.replace("http", scheme, 1)))(proxy={})
    assert p.seen == []


def test_cba_direct_uses_no_proxy_variable(proxy, monkeypatch):
    shared, own = proxy(), proxy()
    monkeypatch.setenv("HTTP_PROXY", shared.url)
    monkeypatch.setenv("SDV_PY_PROXY", shared.url)
    monkeypatch.setenv("CBA_PROXY", own.url)
    monkeypatch.setenv("CBA_DIRECT", "1")
    monkeypatch.setattr(cba, "API", "http://cba.invalid")
    monkeypatch.setattr(cba, "decrypt_body", lambda text, key: {})
    with pytest.raises(AssetFetchError, match=f"after {cba.ATTEMPTS} attempts"):  # with the full retries
        cba._fetch("x", {})
    assert (shared.seen, own.seen) == ([], [])


def _everything_said(exc: BaseException, caplog: pytest.LogCaptureFixture) -> str:
    """The error's text, its traceback with every cause and context, and all log lines."""
    said, seen = [caplog.text, "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))], set()
    todo = [exc]
    while todo:
        err = todo.pop()
        if err is not None and id(err) not in seen:
            seen.add(id(err))
            said += [str(err), repr(err)]
            todo += [err.__cause__, err.__context__]
    return "\n".join(said)


@pytest.mark.parametrize(
    "fault", ["refused_login", "dead_proxy", "malformed_url", "bracketed_login", "bracketed_socks5h", "socks_version"]
)
@pytest.mark.parametrize(
    "get",
    [
        lambda url: rt._get(url, num_retries=1),
        lambda url: euroleague._get(url, num_retries=1),
        lambda url: rt.SESSION.get(url, timeout=10),
        CHROME["plg"],
        CHROME["fiba_page"],
    ],
    ids=["shared", "euroleague", "session", "plg", "fiba_page"],
)
def test_a_failing_proxy_is_never_named_in_an_error_or_a_log(fault, get, proxy, monkeypatch, caplog):
    caplog.set_level(logging.DEBUG)
    p = proxy(status=407, body=b"")
    url = {
        "refused_login": p.url,
        "dead_proxy": f"http://{LOGIN}@127.0.0.1:1",
        "malformed_url": f"http://{LOGIN}@127.0.0.1:notaport",
        # Python 3.11 and 3.12 refuse the brackets with a plain ValueError that quotes what is in them
        "bracketed_login": "http://someuser:[s3cretpw]@127.0.0.1:1",
        "bracketed_socks5h": "socks5h://someuser:[s3cretpw]@127.0.0.1:1",
        "socks_version": f"socks9://{LOGIN}@127.0.0.1:1",
    }[fault]
    monkeypatch.setenv("SDV_PY_PROXY", url)
    with pytest.raises((AssetFetchError, requests.RequestException, ValueError)) as err:
        get("https://league.invalid/api/games")
    said = _everything_said(err.value, caplog)
    assert "the request through the proxy failed" in said
    expected = {"refused_login": "ProxyError", "dead_proxy": "ProxyError", "malformed_url": "InvalidURL"}
    if get in CHROME.values():  # libcurl has its own words for a dead or malformed proxy
        expected = {"refused_login": "ProxyError"}
    assert expected.get(fault, "") in said  # the others: whatever this Python and its SOCKS support raise
    for secret in ("someuser", "s3cretpw", "127.0.0.1", str(p.port), "notaport"):
        assert secret not in said, secret


def test_a_plain_value_error_through_the_proxy_loses_its_text(proxy, monkeypatch):
    """The same on every Python: the transport's ValueError quotes the login, and is not a RequestException."""

    def refuse(*args, **kwargs):
        raise ValueError("'s3cretpw' does not appear to be an IPv4 or IPv6 address")

    monkeypatch.setattr(requests.Session, "request", refuse)
    monkeypatch.setenv("SDV_PY_PROXY", f"http://{LOGIN}@127.0.0.1:1")
    with pytest.raises(requests.exceptions.InvalidProxyURL, match="failed .ValueError.") as err:
        rt.SESSION.get(URL, timeout=10)
    assert err.value.__cause__ is None and err.value.__context__ is None and "s3cretpw" not in str(err.value)


@pytest.mark.parametrize("get", [lambda url: rt._get(url, num_retries=2), lambda url: rt.SESSION.get(url, timeout=10)])
def test_a_login_outside_latin_1_is_not_in_the_error(get, proxy, monkeypatch, caplog):
    """``requests`` encodes the login as Latin-1, and the UnicodeEncodeError it raises holds the whole password."""
    caplog.set_level(logging.DEBUG)
    waits: list = []
    monkeypatch.setattr(rt, "_polite_wait", waits.append)
    monkeypatch.setenv("SDV_PY_PROXY", "http://someuser:s3cretpw\u0142@127.0.0.1:1")
    with pytest.raises((AssetFetchError, requests.RequestException)) as err:
        get(URL)
    said = _everything_said(err.value, caplog)
    assert "UnicodeEncodeError" in said and len(waits) == 1  # the login cannot get better: no retry
    for secret in ("s3cretpw", "\u0142", "\\u0142"):
        assert secret not in said, secret


def test_a_working_proxys_login_is_not_in_the_debug_log(proxy, monkeypatch, caplog):
    caplog.set_level(logging.DEBUG)
    p = proxy()
    monkeypatch.setenv("SDV_PY_PROXY", p.url)
    assert rt._get(URL) == {"ok": True} and len(p.seen) == 1
    assert URL in caplog.text or "/api/games" in caplog.text  # urllib3's own lines are kept
    for secret in ("someuser", "s3cretpw", p.seen[0][2]["Proxy-Authorization"].split()[1]):
        assert secret not in caplog.text, secret


@pytest.mark.parametrize("get", [rt._get, euroleague._get, lambda url: genius._fetch(url, None)])
def test_a_403_through_the_proxy_stops_there(get, proxy, monkeypatch):
    p, other = proxy(status=403, body=b"<html>Access denied</html>"), proxy()
    monkeypatch.setenv("SDV_PY_PROXY", p.url)
    monkeypatch.setenv("CBA_PROXY", other.url)
    with pytest.raises(AssetFetchError, match="403"):
        get(URL)
    assert other.seen == []  # no second route; a direct try would have raised another error: the host never resolves
    assert len(p.seen) == 1  # and so one client identity


BOT_CHECK = {
    "page": {"body": b"<!DOCTYPE html><title>Just a moment...</title>"},
    "header": {"body": b"", "headers": (("cf-mitigated", "challenge"),)},
}


def _cba(url: str) -> object:
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(cba, "API", url)
        return cba._fetch("x", {})


@pytest.mark.parametrize("route", ["proxy", "direct"])
@pytest.mark.parametrize("status", [200, 403, 429, 503])
@pytest.mark.parametrize("sign", sorted(BOT_CHECK))
@pytest.mark.parametrize(
    "get",
    [
        rt._get,
        euroleague._get,
        aba._fetch,
        proa._fetch,
        lambda url: genius._fetch(url, None),
        _cba,
        *(CHROME[name] for name in sorted(CHROME)),
        lambda url: unrivaled._get(url.replace("/api/games", "/schedule")),
    ],
    ids=["shared", "euroleague", "aba", "proa", "genius", "cba", *sorted(CHROME), "unrivaled"],
)
def test_a_bot_check_is_an_error_after_one_request(get, sign, status, route, proxy, monkeypatch):
    p = proxy(status=status, **BOT_CHECK[sign])
    if route == "proxy":
        monkeypatch.setenv("SDV_PY_PROXY", p.url)
    with pytest.raises(AssetFetchError, match=f"HTTP {status} with a bot-check page"):
        get(URL if route == "proxy" else f"http://127.0.0.1:{p.port}/api/games")  # direct: it plays the league's host
    assert len(p.seen) == 1


def test_a_cookie_does_not_stop_the_euroleague_cache(proxy, monkeypatch):
    p = proxy(headers=(("Set-Cookie", "lb=1; Path=/"),))
    url = f"http://127.0.0.1:{p.port}/v2/competitions"
    previous = cache.get_cache_mode()
    cache.set_cache_mode("memory")
    try:
        for _ in range(3):
            for n in (1, 2):
                assert euroleague._get(url, {"n": n}, cache_ttl=60) == {"ok": True}
    finally:
        cache.clear_cache()
        cache.set_cache_mode(previous)
    assert len(p.seen) == 2


@pytest.mark.parametrize("get", [rt._get, euroleague._get, aba._fetch])
def test_an_ordinary_429_is_still_retried(get, proxy, monkeypatch):
    p = proxy(status=429, body=b"<title>Too many requests</title>")
    monkeypatch.setenv("SDV_PY_PROXY", p.url)
    try:
        get(URL)  # ABA's getter returns the last response; the others raise
    except AssetFetchError:
        pass
    assert len(p.seen) > 1
