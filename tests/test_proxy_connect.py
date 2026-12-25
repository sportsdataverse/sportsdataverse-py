"""The shared session's HTTPS proxy tunnel names its destination in ``Host`` (NM-0378).

``http.client`` sends that header on a ``CONNECT`` only from Python 3.12 on, and ProxyBonanza
answers 502 without it. The proxy here is a local socket that records the request, so what is
checked is what goes over the wire.
"""

from __future__ import annotations

import socket
import threading

import pytest
import requests

from sportsdataverse import dl_utils
from sportsdataverse._proxy_connect import ProxyHostAdapter


def _connect_request(session: requests.Session, url: str) -> list[str]:
    """The lines a proxy receives when ``session`` asks it for ``url``."""
    received: list[str] = []
    with socket.create_server(("127.0.0.1", 0)) as server:
        server.settimeout(10)

        def refuse() -> None:
            client, _ = server.accept()
            with client:
                data = b""
                while b"\r\n\r\n" not in data:
                    data += client.recv(4096)
                received.append(data.decode())
                client.sendall(b"HTTP/1.1 502 Bad Gateway\r\n\r\n")

        thread = threading.Thread(target=refuse, daemon=True)
        thread.start()
        proxy = f"http://user:pass@127.0.0.1:{server.getsockname()[1]}"
        with pytest.raises(requests.exceptions.ProxyError):
            session.get(url, proxies={"http": proxy, "https": proxy}, timeout=10)
        thread.join(10)
    return received[0].split("\r\n")


@pytest.mark.parametrize(
    ("url", "target"),
    [
        ("https://site.api.espn.com/apis/site/v2", "site.api.espn.com:443"),
        ("https://example.com:8443/", "example.com:8443"),
        ("https://[::1]:8443/", "[::1]:8443"),  # Python 3.13 itself writes ``::1:8443`` here
    ],
)
def test_the_shared_session_names_the_tunnel_destination(url: str, target: str) -> None:
    lines = _connect_request(dl_utils._SHARED_SESSION, url)
    assert lines[0].startswith(f"CONNECT {target} HTTP/1.")
    assert [line for line in lines if line.lower().startswith("host:")] == [f"Host: {target}"]
    assert any(line.startswith("Proxy-Authorization: Basic ") for line in lines)


def test_the_header_is_added_once_per_destination_not_kept_from_the_first() -> None:
    session = requests.Session()
    session.mount("https://", ProxyHostAdapter())
    for host in ("a.example", "b.example"):
        lines = _connect_request(session, f"https://{host}/")
        assert [line for line in lines if line.lower().startswith("host:")] == [f"Host: {host}:443"]


def test_direct_requests_keep_urllib3s_own_pool() -> None:
    adapter = dl_utils._SHARED_SESSION.get_adapter("https://site.api.espn.com/")
    assert isinstance(adapter, ProxyHostAdapter)
    assert type(adapter.poolmanager.connection_from_url("https://example.com/")).__name__ == "HTTPSConnectionPool"
