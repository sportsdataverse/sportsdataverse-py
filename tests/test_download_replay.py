"""Replay the download contract measured before the cache and retry refactor.

Only transport outcomes are injected. The successful and truncated bytes come
from the same 16 checked-in HockeyTech captures on every platform.
"""

from __future__ import annotations

import hashlib
import json
import random
from datetime import timedelta, timezone
from pathlib import Path
from unittest.mock import Mock

import pytest
import requests

from sportsdataverse import cache, dl_utils
from sportsdataverse.errors import NoDataError

from tools._download_replay import SCENARIOS, URL as _URL, VIEWS as _VIEWS, Clock as _Clock, Transport

_CAPTURES = Path(__file__).parent / "fixtures" / "hockeytech"


def _assert_cache(directory: Path, mode: str, name: str, raw: bytes, stored: bool) -> None:
    key = hashlib.sha256(f"{_URL}?view={name}".encode()).hexdigest()[:32]
    entry = {"saved_at": _Clock.now(timezone.utc).isoformat(), "url": _URL, "body": json.loads(raw)}
    assert cache._MEMORY_CACHE == ({key: entry} if stored and mode == "memory" else {})
    expected = {}
    if stored and mode == "filesystem":
        expected[f"{key}.json"] = json.dumps(entry, ensure_ascii=False).encode()
    assert {path.name: path.read_bytes() for path in directory.iterdir()} == expected


def _assert_outcome(download, outcome, stored, raw, partial):
    if outcome == 404:
        with pytest.raises(NoDataError) as exc:
            download()
        assert str(exc.value) == f"No data found for {_URL}"
    elif outcome == "error":
        with pytest.raises(requests.exceptions.ChunkedEncodingError, match="^body interrupted$"):
            download()
    else:
        result = download()
        assert result.status_code == (503 if outcome == 503 else 200)
        assert getattr(result, "from_cache", False) is stored
        if stored:
            assert result.json() == json.loads(raw)
        else:
            assert result.content == (partial if outcome == "partial" else raw)


def _replay(monkeypatch, tmp_path, view, mode, sequence, outcomes, retries):
    name = f"{view}.json"
    raw = (_CAPTURES / name).read_bytes()
    partial = raw[: len(raw) // 2]
    transport = Transport(raw, sequence)
    wait = Mock(return_value=0)
    monkeypatch.setattr(dl_utils, "_wait", wait)
    monkeypatch.setenv("SDV_PY_CACHE_DIR", str(tmp_path))
    monkeypatch.setattr(cache, "_MEMORY_CACHE", {})

    with requests.Session() as session:
        monkeypatch.setattr(dl_utils, "_SHARED_SESSION", session)
        monkeypatch.setattr(session, "get", transport.get)

        def download():
            return dl_utils.download(_URL, params={"view": name}, cache_ttl=timedelta(hours=1), num_retries=retries)

        # A successful recovery is immediately reusable. A partial first
        # response instead requires a fresh request on the second call.
        expected_calls = 0
        expected_waits = 0
        stored = False
        for outcome, budget in outcomes:
            if not stored:
                expected_calls += budget
                expected_waits += budget - 1
            _assert_outcome(download, outcome, stored, raw, partial)
            expected = {"params": {"view": name}, "proxies": None, "headers": None, "timeout": 30}
            assert transport.sent == [(_URL, expected)] * expected_calls
            assert wait.call_count == expected_waits
            stored = mode != "off" and outcome == 200
            _assert_cache(tmp_path, mode, name, raw, stored)


# Each pair specifies (result, network attempts on a miss) for one call.
@pytest.mark.parametrize("mode", ["off", "memory", "filesystem"])
@pytest.mark.parametrize(
    "sequence, outcomes, retries",
    [pytest.param(sequence, outcomes, retries, id=name) for name, sequence, outcomes, retries in SCENARIOS],
)
def test_download_replay(monkeypatch, tmp_path, mode, sequence, outcomes, retries):
    monkeypatch.delenv("SDV_PY_HTTP_MAX_WAIT", raising=False)
    monkeypatch.delenv("SDV_PY_HTTP_TIMEOUT", raising=False)
    monkeypatch.setattr(cache, "_MODE", mode)
    monkeypatch.setattr(cache, "datetime", _Clock)
    monkeypatch.setattr(dl_utils, "random", random.Random(0))

    for view in _VIEWS:
        directory = tmp_path / view
        directory.mkdir()
        with monkeypatch.context() as isolated:
            _replay(isolated, directory, view, mode, sequence, outcomes, retries)


@pytest.mark.parametrize("mode", ["off", "memory"])
def test_download_preserves_caller_response_and_session(monkeypatch, mode):
    """A successful cache write must not consume ownership of the caller's resources."""
    raw = (_CAPTURES / f"{_VIEWS[0]}.json").read_bytes()
    transport = Transport(raw, (200,))
    response = transport.get(_URL)
    monkeypatch.setattr(cache, "_MODE", mode)
    monkeypatch.setattr(cache, "_MEMORY_CACHE", {})
    with requests.Session() as session:
        send = Mock(return_value=response)
        monkeypatch.setattr(session, "get", send)
        monkeypatch.setattr(session, "close", Mock(wraps=session.close))
        monkeypatch.setattr(response, "close", Mock(wraps=response.close))

        answer = dl_utils.download(_URL, params={"missing": None}, cache_ttl=3600, session=session)
        assert answer is response
        assert answer.content == raw
        second = dl_utils.download(_URL, cache_ttl=3600, session=session)
        assert second.json() == json.loads(raw)
        assert send.call_count == (1 if mode == "memory" else 2)
        session.close.assert_not_called()
        response.close.assert_not_called()


def test_persistence_failure_does_not_repeat_a_successful_request(monkeypatch):
    raw = (_CAPTURES / f"{_VIEWS[0]}.json").read_bytes()
    response = Transport(raw, (200,)).get(_URL)
    monkeypatch.setattr(cache, "_MODE", "memory")
    monkeypatch.setattr(cache, "_MEMORY_CACHE", {})
    save = Mock(side_effect=OSError("cache unavailable"))
    monkeypatch.setattr(cache, "cache_set", save)
    with requests.Session() as session:
        send = Mock(return_value=response)
        monkeypatch.setattr(session, "get", send)
        assert dl_utils.download(_URL, session=session, cache_ttl=3600) is response
        send.assert_called_once()
        save.assert_called_once()
        assert response.content == raw


def test_retry_budget_does_not_cover_persistence(monkeypatch):
    raw = (_CAPTURES / f"{_VIEWS[0]}.json").read_bytes()
    response = Transport(raw, (200,)).get(_URL)
    # An unexpected I/O error outside cache_set's best-effort handling is
    # local. Retrying the transport only repeats a successful request.
    finish = Mock(side_effect=OSError("local persistence error?token=private-marker"))
    monkeypatch.setattr(dl_utils._DownloadCache, "finish", finish)
    monkeypatch.setattr(cache, "_MODE", "off")
    monkeypatch.setattr(dl_utils, "_wait", lambda *args: 0)
    with requests.Session() as session:
        send = Mock(return_value=response)
        monkeypatch.setattr(session, "get", send)
        with pytest.raises(OSError, match="local persistence") as failure:
            dl_utils.download(_URL, session=session, num_retries=2)
        assert "private-marker" not in str(failure.value)
        send.assert_called_once()
        finish.assert_called_once_with(response, 200)
