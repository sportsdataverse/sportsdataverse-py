"""Replay the download contract measured before the cache and retry refactor.

Only transport outcomes are injected. The successful and truncated bytes come
from the same 16 checked-in HockeyTech captures on every platform.
"""

from __future__ import annotations

import hashlib
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock

import pytest
import requests

from sportsdataverse import cache, dl_utils
from sportsdataverse.errors import NoDataError

_URL = "https://lscluster.hockeytech.com/feed/index.php"
_CAPTURES = Path(__file__).parent / "fixtures" / "hockeytech"
_VIEWS = (
    "ahl_schedule_94",
    "ahl_seasons",
    "ahl_standings_90",
    "ajhl_goals_18337",
    "ajhl_seasons",
    "bchl_seasons",
    "cchl_seasons",
    "chl_seasons",
    "echl_seasons",
    "echl_standings_73",
    "gojhl_seasons",
    "kijhl_seasons",
    "mhl_seasons",
    "mjhl_seasons",
    "nojhl_seasons",
    "ohl_seasons",
)


class _Clock(datetime):
    @classmethod
    def now(cls, tz=None):
        return cls(2026, 12, 27, 15, 50, tzinfo=tz)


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
    sent = []
    wait = Mock(return_value=0)
    monkeypatch.setattr(dl_utils, "_wait", wait)

    def send(target, **kwargs):
        # The last outcome repeats once the recorded sequence is exhausted.
        outcome = sequence[min(len(sent), len(sequence) - 1)]
        sent.append((target, kwargs))
        if outcome == "error":
            raise requests.exceptions.ChunkedEncodingError("body interrupted")
        response = requests.Response()
        response.url = target
        response.status_code = outcome if isinstance(outcome, int) else 200
        response.headers["Content-Type"] = "application/octet-stream" if outcome == "binary" else "application/json"
        response._content = partial if outcome == "partial" else raw
        return response

    monkeypatch.setenv("SDV_PY_CACHE_DIR", str(tmp_path))
    monkeypatch.setattr(cache, "_MEMORY_CACHE", {})

    with requests.Session() as session:
        monkeypatch.setattr(dl_utils, "_SHARED_SESSION", session)
        monkeypatch.setattr(session, "get", send)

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
            assert sent == [(_URL, expected)] * expected_calls
            assert wait.call_count == expected_waits
            stored = mode != "off" and outcome == 200
            _assert_cache(tmp_path, mode, name, raw, stored)


# Each pair specifies (result, network attempts on a miss) for one call.
@pytest.mark.parametrize("mode", ["off", "memory", "filesystem"])
@pytest.mark.parametrize(
    "sequence, outcomes, retries",
    [
        pytest.param((200,), ((200, 1), (200, 1)), 2, id="ok"),
        pytest.param((404,), ((404, 1), (404, 1)), 2, id="missing"),
        pytest.param((429, 200), ((200, 2), (200, 1)), 2, id="rate-limit"),
        pytest.param((503,), ((503, 3), (503, 3)), 2, id="unavailable"),
        pytest.param(("partial", 200), (("partial", 1), (200, 1)), 2, id="truncated"),
        pytest.param(("binary",), (("binary", 1), ("binary", 1)), 2, id="octet-stream"),
        pytest.param(("error", 200), ((200, 2), (200, 1)), 2, id="interrupted"),
        pytest.param(("error",), (("error", 3), ("error", 3)), 2, id="exhausted"),
        pytest.param((429, "error", 200), ((200, 3), (200, 1)), 2, id="mixed-retries"),
        pytest.param((503,) * 5 + (200,), ((503, 5), (200, 1)), 8, id="status-retries-capped"),
        pytest.param((429, "error", 503, 503, 503, 503, 200), ((503, 6), (200, 1)), 8, id="separate-status-budget"),
        pytest.param(
            ("error", "error", "error", 200), (("error", 3), (200, 1), (200, 1)), 2, id="cold-recovery-warm-read"
        ),
    ],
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
