"""Offline transport evidence for data-diff. Never count a request trace as a parser frame."""

from __future__ import annotations

import hashlib
import json
import os
import random
import tempfile
from contextlib import ExitStack
from datetime import datetime, timedelta, tzinfo
from itertools import product
from pathlib import Path
from typing import Any
from unittest.mock import Mock, patch

import requests

URL = "https://lscluster.hockeytech.com/feed/index.php"
MODES = ("off", "memory", "filesystem")
VIEWS = (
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

# id, injected responses, expected (outcome, attempts) for each call, retry limit.
SCENARIOS = (
    ("ok", (200,), ((200, 1), (200, 1)), 2),
    ("missing", (404,), ((404, 1), (404, 1)), 2),
    ("rate-limit", (429, 200), ((200, 2), (200, 1)), 2),
    ("unavailable", (503,), ((503, 3), (503, 3)), 2),
    ("truncated", ("partial", 200), (("partial", 1), (200, 1)), 2),
    ("octet-stream", ("binary",), (("binary", 1), ("binary", 1)), 2),
    ("interrupted", ("error", 200), ((200, 2), (200, 1)), 2),
    ("exhausted", ("error",), (("error", 3), ("error", 3)), 2),
    ("mixed-retries", (429, "error", 200), ((200, 3), (200, 1)), 2),
    ("status-retries-capped", (503, 503, 503, 503, 503, 200), ((503, 5), (200, 1)), 8),
    ("separate-status-budget", (429, "error", 503, 503, 503, 503, 200), ((503, 6), (200, 1)), 8),
    ("cold-recovery-warm-read", ("error", "error", "error", 200), (("error", 3), (200, 1), (200, 1)), 2),
)


class Clock(datetime):
    @classmethod
    def now(cls, tz: tzinfo | None = None) -> Clock:
        return cls(2026, 12, 27, 15, 50, tzinfo=tz)


class Transport:
    """Script the wire only. The checkout under test handles cache, errors and retries."""

    def __init__(self, raw: bytes, sequence: tuple):
        self.raw = raw
        self.sequence = sequence
        self.sent: list[tuple[str, dict]] = []

    def get(self, target: str, **kwargs: Any) -> requests.Response:
        outcome = self.sequence[min(len(self.sent), len(self.sequence) - 1)]
        self.sent.append((target, kwargs))
        if outcome == "error":
            raise requests.exceptions.ChunkedEncodingError("body interrupted")
        response = requests.Response()
        response.url = target
        response.status_code = outcome if isinstance(outcome, int) else 200
        response.headers["Content-Type"] = "application/octet-stream" if outcome == "binary" else "application/json"
        response._content = self.raw[: len(self.raw) // 2] if outcome == "partial" else self.raw
        return response


def _fingerprint(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def _collect(directory: Path, name: str, mode: str, raw: bytes, scenario: tuple) -> dict[str, Any]:
    from sportsdataverse import cache, dl_utils
    from sportsdataverse.errors import NoDataError

    _, sequence, calls, retries = scenario
    transport = Transport(raw, sequence)
    wait = Mock(return_value=0)
    routes = []
    attempts = []
    results: list[dict[str, Any]] = []
    with ExitStack() as stack:
        session = stack.enter_context(requests.Session())
        stack.enter_context(patch.object(session, "get", transport.get))
        stack.enter_context(patch.multiple(dl_utils, _SHARED_SESSION=session, _wait=wait, random=random.Random(0)))
        stack.enter_context(patch.multiple(cache, _MEMORY_CACHE={}, _MODE=mode, datetime=Clock))
        stack.enter_context(patch.dict(os.environ, SDV_PY_CACHE_DIR=str(directory)))
        for var in ("SDV_PY_HTTP_MAX_WAIT", "SDV_PY_HTTP_TIMEOUT"):
            os.environ.pop(var, None)
        for _ in calls:
            start, waits = len(transport.sent), wait.call_count
            try:
                r = dl_utils.download(URL, params={"view": name}, cache_ttl=timedelta(hours=1), num_retries=retries)
            except (NoDataError, requests.exceptions.ChunkedEncodingError) as exc:
                results.append({"raised": type(exc).__name__})
            else:
                hit = getattr(r, "from_cache", False)
                digest = _fingerprint(r.json()) if hit else hashlib.sha256(r.content).hexdigest()
                results.append({"status": r.status_code, "cached": hit, "digest": digest})
            sent = transport.sent[start:]
            # Repeating the same request changes the attempt count only. Keep
            # request material out of PR comments and downloadable artifacts.
            routes.append(list(dict.fromkeys(_fingerprint(request) for request in sent)))
            attempts.append([len(sent), wait.call_count - waits])
    return {"routes": routes, "attempts": attempts, "results": results}


def collect(root: Path) -> dict[str, dict]:
    """Compare the same real bytes on both sides, including the same interrupted responses."""
    traces: dict[str, dict] = {}
    with (
        tempfile.TemporaryDirectory() as tmp,
        patch.object(requests.Session, "send", side_effect=AssertionError("network disabled")),
    ):
        for view in VIEWS:
            name = f"{view}.json"
            path = root / "tests/fixtures/hockeytech" / name
            if not path.is_file():
                continue
            raw = path.read_bytes()
            digest = hashlib.sha256(raw).hexdigest()
            for mode, scenario in product(MODES, SCENARIOS):
                key = f"{view}/{mode}/{scenario[0]}"
                directory = Path(tmp) / str(len(traces))
                directory.mkdir()
                try:
                    traces[key] = dict(input=digest, **_collect(directory, name, mode, raw, scenario))
                except Exception as exc:  # noqa: BLE001 -- a failed download is a finding, never a frame
                    traces[key] = {"error": type(exc).__name__}
    return traces


def compare(before: dict, after: dict) -> dict[str, list[str]]:
    """Report overlapping failure categories independently, even when both profiles lack a trace."""
    findings: dict[str, list[str]] = {
        key: []
        for key in (
            "missing",
            "errors",
            "different inputs",
            "changed routes",
            "changed retry counts",
            "changed results",
        )
    }
    for view, mode, scenario in product(VIEWS, MODES, SCENARIOS):
        key = f"{view}/{mode}/{scenario[0]}"
        a, b = before.get(key), after.get(key)
        if not a or not b:
            findings["missing"].append(key)
        elif "error" in a or "error" in b:
            findings["errors"].append(key)
        elif not a.get("input") or a["input"] != b.get("input"):
            findings["different inputs"].append(key)
        else:
            if a["routes"] != b["routes"]:
                findings["changed routes"].append(key)
            if a["attempts"] != b["attempts"]:
                findings["changed retry counts"].append(key)
            if a["results"] != b["results"]:
                findings["changed results"].append(key)
    return findings


TRIGGER_PATHS = {
    "sportsdataverse/dl_utils.py",
    "sportsdataverse/cache.py",
    "tests/test_download_replay.py",
    "tools/_download_replay.py",
}
COUNT = len(VIEWS) * len(MODES) * len(SCENARIOS)


def captures() -> list[str]:
    return [f"tests/fixtures/hockeytech/{view}.json" for view in VIEWS]
