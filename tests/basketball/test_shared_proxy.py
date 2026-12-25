"""``SDV_PY_PROXY`` in the shared basketball session, against a stand-in proxy on this machine.

Every target host ends in ``.invalid`` and so never resolves: an answer can only have come through the proxy.
"""

from __future__ import annotations

import logging
import threading
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import requests

from sportsdataverse import dl_utils
from sportsdataverse._proxy_connect import ProxyHostAdapter
from sportsdataverse.basketball import basketball_runtime as rt
from sportsdataverse.basketball.aba import aba_runtime as aba
from sportsdataverse.basketball.cba import cba_runtime as cba
from sportsdataverse.basketball.euroleague import euroleague_runtime as euroleague
from sportsdataverse.basketball.genius import genius_runtime as genius
from sportsdataverse.basketball.lba import lba_runtime as lba
from sportsdataverse.basketball.tbf import tbf_runtime as tbf
from sportsdataverse.errors import AssetFetchError

URL = "http://league.invalid/api/games"
LOGIN = "someuser:s3cretpw"
SESSIONS = {
    "shared": rt.SESSION,
    "no_redirect": rt.NOREDIRECT_SESSION,
    "aba": aba.SESSION,
    "euroleague": euroleague.SESSION,
    "lba": lba.SESSION,
    "tbf": tbf.SESSION,
}


class StandInProxy:
    """A local HTTP proxy that answers every request itself and records it."""

    def __init__(self, status: int = 200, body: bytes = b'{"ok": true}') -> None:
        self.seen: list = []
        proxy = self

        class Handler(BaseHTTPRequestHandler):
            def _answer(self) -> None:
                proxy.seen.append((self.command, self.path, dict(self.headers)))
                self.send_response(status)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            do_GET = do_CONNECT = _answer

            def log_message(self, *args: object) -> None:
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        self.url = f"http://{LOGIN}@127.0.0.1:{self.port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()


@pytest.fixture
def proxy(monkeypatch):
    """Start stand-in proxies; waits and retry delays are skipped and no other proxy variable is set."""
    for name in ("SDV_PY_PROXY", "GENIUS_PROXY", "CBA_PROXY", "CBA_DIRECT", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.lower(), raising=False)
    monkeypatch.setattr(rt, "_polite_wait", lambda *a, **k: None)
    monkeypatch.setattr(dl_utils, "_retry_delay", lambda *a, **k: 0.0)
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


@pytest.mark.parametrize("fault", ["refused_login", "dead_proxy", "malformed_url"])
@pytest.mark.parametrize(
    "get",
    [
        lambda url: rt._get(url, num_retries=1),
        lambda url: euroleague._get(url, num_retries=1),
        lambda url: rt.SESSION.get(url, timeout=10),
    ],
    ids=["shared", "euroleague", "session"],
)
def test_a_failing_proxy_is_never_named_in_an_error_or_a_log(fault, get, proxy, monkeypatch, caplog):
    caplog.set_level(logging.DEBUG)
    p = proxy(status=407, body=b"")
    url = {
        "refused_login": p.url,
        "dead_proxy": f"http://{LOGIN}@127.0.0.1:1",
        "malformed_url": f"http://{LOGIN}@127.0.0.1:notaport",
    }[fault]
    monkeypatch.setenv("SDV_PY_PROXY", url)
    with pytest.raises((AssetFetchError, requests.RequestException, ValueError)) as err:
        get("https://league.invalid/api/games")
    said = _everything_said(err.value, caplog)
    assert "InvalidURL" in said if fault == "malformed_url" else "ProxyError" in said
    for secret in ("someuser", "s3cretpw", "127.0.0.1", str(p.port), "notaport"):
        assert secret not in said, secret


@pytest.mark.parametrize("address", ["http://localhost:{port}", f"http://{LOGIN}@LOCALHOST:{{port}}"])
def test_a_working_proxy_is_not_named_in_the_debug_log(address, proxy, monkeypatch, caplog):
    """For a plain-http URL urllib3 connects to the proxy itself and logs that host and port at DEBUG."""
    caplog.set_level(logging.DEBUG)
    p = proxy()
    monkeypatch.setenv("SDV_PY_PROXY", address.format(port=p.port))
    assert rt._get(URL) == {"ok": True} and len(p.seen) == 1
    for secret in ("someuser", "s3cretpw", "localhost", str(p.port)):
        assert secret not in caplog.text.lower(), secret


@pytest.mark.parametrize("get", [rt._get, euroleague._get, lambda url: genius._fetch(url, None)])
def test_a_403_through_the_proxy_stops_there(get, proxy, monkeypatch):
    p, other = proxy(status=403, body=b"<html>Access denied</html>"), proxy()
    monkeypatch.setenv("SDV_PY_PROXY", p.url)
    monkeypatch.setenv("CBA_PROXY", other.url)
    with pytest.raises(AssetFetchError, match="403"):
        get(URL)
    assert other.seen == []  # no second route; a direct try would have raised another error: the host never resolves
    assert len(p.seen) == 1  # and so one client identity


@pytest.mark.parametrize("get", [rt._get, euroleague._get])
def test_a_bot_check_page_through_the_proxy_is_an_error_after_one_request(get, proxy, monkeypatch):
    p = proxy(body=b"<!DOCTYPE html><title>Just a moment...</title>")
    monkeypatch.setenv("SDV_PY_PROXY", p.url)
    with pytest.raises(AssetFetchError):
        get(URL)
    assert len(p.seen) == 1
