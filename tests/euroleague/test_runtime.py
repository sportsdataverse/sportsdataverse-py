"""The family runtime picks the body contract by host.

``api-live.euroleague.net`` answers XML unless asked for JSON, so the runtime must always
ask; ``live.euroleague.net/api`` answers JSON by default and its empty 200 body means "no
such game", which must come back as ``{}`` -- never the shared getter's ``AssetFetchError``.
"""

from __future__ import annotations

import io
import json
from typing import Any, Dict

import pytest
import requests
from requests.adapters import HTTPAdapter

from sportsdataverse import dl_utils
from sportsdataverse.basketball import basketball_runtime as bb
from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.basketball.euroleague import euroleague_runtime as rt


class _Resp:
    """A minimal ``requests.Response`` stand-in for the transport."""

    def __init__(self, text: str, status_code: int = 200) -> None:
        self.text = text
        self.status_code = status_code

    def json(self) -> Any:
        return json.loads(self.text)


def test_runtime_get_sends_accept_json(monkeypatch):
    seen: dict = {}

    def fake(url, params=None, **kw):
        seen.update(kw)
        return {}

    monkeypatch.setattr(rt._rt, "_get", fake)
    rt._get("https://api-live.euroleague.net/v2/competitions")
    assert seen["headers"]["Accept"] == "application/json"


def test_v3_host_also_gets_accept_json(monkeypatch):
    seen: dict = {}
    monkeypatch.setattr(rt._rt, "_get", lambda u, p=None, **kw: seen.update(kw))
    rt._get("https://api-live.euroleague.net/v3/competitions/E/seasons/E2025/rounds/1/basicstandings")
    assert seen["headers"] == {"Accept": "application/json"}


def test_caller_headers_merge_without_losing_accept(monkeypatch):
    seen: dict = {}
    monkeypatch.setattr(rt._rt, "_get", lambda u, p=None, **kw: seen.update(kw))
    rt._get("u", headers={"X-Test": "1"})
    assert seen["headers"] == {"Accept": "application/json", "X-Test": "1"}


def _live(monkeypatch: pytest.MonkeyPatch, resp: _Resp) -> Dict[str, Any]:
    """Route the live host through a fake transport; return what it was called with."""
    seen: Dict[str, Any] = {}

    def download(url, **kw):
        seen["url"] = url
        seen.update(kw)
        return resp

    monkeypatch.setattr(rt._rt, "download", download)
    return seen


def test_live_host_sends_no_accept_header_and_strips_none_params(monkeypatch):
    seen = _live(monkeypatch, _Resp('{"Rows": []}'))
    out = rt._get(f"{rt.LIVE_HOST}/Points", {"gamecode": 1, "seasoncode": "E2025", "x": None})
    assert out == {"Rows": []}
    assert seen["url"] == "https://live.euroleague.net/api/Points"
    assert seen["params"] == {"gamecode": 1, "seasoncode": "E2025"}
    assert "headers" not in seen


def test_live_empty_200_body_is_the_no_such_game_sentinel(monkeypatch):
    """``/Points?gamecode=9999`` answers 200 with an empty body -> ``{}``, not ``AssetFetchError``."""
    _live(monkeypatch, _Resp(""))
    assert rt._get(f"{rt.LIVE_HOST}/Points", {"gamecode": 9999, "seasoncode": "E2025"}) == {}


def test_live_host_keeps_the_error_vocabulary(monkeypatch):
    _live(monkeypatch, _Resp("", 404))
    with pytest.raises(NoDataError):
        rt._get(f"{rt.LIVE_HOST}/Header", {"gamecode": 1, "seasoncode": "E2025"})
    _live(monkeypatch, _Resp("<html>blocked</html>", 403))
    with pytest.raises(AssetFetchError):
        rt._get(f"{rt.LIVE_HOST}/Header", {"gamecode": 1, "seasoncode": "E2025"})
    _live(monkeypatch, _Resp("<html>not json</html>", 200))
    with pytest.raises(AssetFetchError):
        rt._get(f"{rt.LIVE_HOST}/Header", {"gamecode": 1, "seasoncode": "E2025"})


def test_api_live_empty_200_body_still_raises(monkeypatch):
    """Only the live host softens an empty 200; on api-live it stays a failed fetch."""
    monkeypatch.setattr(rt._rt, "download", lambda url, **kw: _Resp(""))
    with pytest.raises(AssetFetchError):
        rt._get("https://api-live.euroleague.net/v2/competitions")


def test_requests_are_four_seconds_apart_over_both_hosts_retries_and_redirects_included(monkeypatch):
    clock = {"now": 1000.0}
    monkeypatch.setattr(bb.time, "monotonic", lambda: clock["now"])
    monkeypatch.setattr(bb.time, "sleep", lambda s: clock.update(now=clock["now"] + s))
    monkeypatch.setattr(bb, "_last", {})
    monkeypatch.setattr(dl_utils, "_retry_delay", lambda *a, **k: 0.0)
    monkeypatch.delenv("SDV_PY_PROXY", raising=False)
    api = "https://api-live.euroleague.net/v2/competitions"
    answers = [(503, {}), (302, {"Location": api + "/"}), (200, {}), (200, {})]
    sent: list = []

    class Site(HTTPAdapter):
        def send(self, request, **kwargs):
            sent.append((clock["now"], request.url))
            resp = requests.Response()
            resp.status_code, headers = answers[len(sent) - 1]
            resp.headers.update(headers)
            resp.raw, resp._content = io.BytesIO(b""), b'{"data": []}'
            resp.request, resp.url = request, request.url
            return resp

    session = bb.SpacedSession(rt.INTERVAL, clock=rt.LIVE_HOST)
    session.mount("https://", Site())
    monkeypatch.setattr(rt, "SESSION", session)
    rt._get(api)
    rt._get(f"{rt.LIVE_HOST}/Header", {"gamecode": 1, "seasoncode": "E2025"})
    assert [b[0] - a[0] for a, b in zip(sent, sent[1:])] == [4.0, 4.0, 4.0]
    assert [url.split("/")[2] for _, url in sent] == ["api-live.euroleague.net"] * 3 + ["live.euroleague.net"]


def test_the_shipped_session_is_the_spaced_one():
    assert isinstance(rt.SESSION, bb.SpacedSession)
    assert (rt.SESSION.interval, rt.SESSION.clock) == (4.0, rt.LIVE_HOST)
    assert 403 not in rt.RETRY_STATUSES and {429, 503} <= rt.RETRY_STATUSES
