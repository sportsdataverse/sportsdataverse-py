"""The shared ``-raw`` repo reader (``sportsdataverse/raw_source.py``), on real captures.

HTTP answers come from a stub of the transport that serves this repo's own fixture files. The last test reads
the same game over the network and from a local copy of it (``SDV_PY_LIVE_TESTS=1``).
"""

from __future__ import annotations

import gzip
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from sportsdataverse import dl_utils, raw_source
from sportsdataverse.errors import AssetFetchError, NoDataError, RawStoreMissError
from sportsdataverse.nba import nba_possessions as npo
from sportsdataverse.raw_source import raw_checkout, raw_read, raw_read_json

REPO = "hoopR-nba-stats-raw"
GAME = "0022500595"
GZ = (Path(__file__).parent / "fixtures/nba_lineup_totals" / GAME / "gamerotation.json.gz").read_bytes()
PLAIN = gzip.decompress(GZ)
REL = f"nba_stats/json/gamerotation/2026/{GAME}.json"
BASE = f"https://raw.githubusercontent.com/sportsdataverse/{REPO}/main"


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    for name in [n for n in os.environ if n.startswith("SDV_RAW_")]:
        monkeypatch.delenv(name)
    monkeypatch.setattr(raw_source, "_LAST_HIT_GZ", {})


class _Host:
    """``download`` answering from ``files`` ({url: bytes or status}); a url it lacks is a 404."""

    def __init__(self, files):
        self.files, self.asked = files, []

    def __call__(self, url, **_kwargs):
        self.asked.append(url)
        found = self.files.get(url)
        if found is None:
            raise NoDataError(url)
        status, content = (found, b"") if isinstance(found, int) else (200, found)
        return type("Resp", (), {"status_code": status, "content": content})()


@pytest.fixture
def host(monkeypatch):
    stub = _Host({})
    monkeypatch.setattr(dl_utils, "download", stub)
    return stub


def _put(root: Path, rel: str, data: bytes) -> None:
    (root / rel).parent.mkdir(parents=True, exist_ok=True)
    (root / rel).write_bytes(data)


@pytest.mark.parametrize("rel", [REL, REL + ".gz"])
@pytest.mark.parametrize(("name", "data"), [(REL, PLAIN), (REL + ".gz", GZ), (REL, GZ), (REL + ".gz", PLAIN)])
def test_any_name_and_either_encoding_reads_the_same_bytes(tmp_path, monkeypatch, host, rel, name, data):
    host.files[f"{BASE}/{name}"] = data
    assert raw_read(REPO, rel) == PLAIN
    _put(tmp_path / REPO, name, data)
    monkeypatch.setenv("SDV_RAW_ROOT", str(tmp_path))
    host.files.clear()
    host.asked.clear()
    assert raw_read(REPO, rel) == PLAIN
    assert host.asked == []


def test_a_repos_own_variable_beats_the_shared_root(tmp_path, monkeypatch, host):
    _put(tmp_path / "all" / REPO, REL, b"shared")
    _put(tmp_path / "one", REL, b"own")
    monkeypatch.setenv("SDV_RAW_ROOT", str(tmp_path / "all"))
    assert raw_read(REPO, REL) == b"shared"
    monkeypatch.setenv("SDV_RAW_HOOPR_NBA_STATS_RAW", str(tmp_path / "one"))
    assert raw_read(REPO, REL) == b"own"
    monkeypatch.setenv("SDV_RAW_HOOPR_NBA_STATS_RAW", "https://cdn.example/x/")
    host.files[f"https://cdn.example/x/{REL}"] = b"url"
    assert raw_read(REPO, REL) == b"url"


def test_a_file_the_checkout_lacks_is_read_over_http_unless_strict(tmp_path, monkeypatch, host):
    host.files[f"{BASE}/{REL}"] = PLAIN
    monkeypatch.setenv("SDV_RAW_ROOT", str(tmp_path))
    assert raw_read(REPO, REL) == PLAIN
    monkeypatch.setenv("SDV_RAW_MODE", "local-strict")
    with pytest.raises(RawStoreMissError, match="does not hold it"):
        raw_read(REPO, REL)
    monkeypatch.delenv("SDV_RAW_ROOT")
    with pytest.raises(RawStoreMissError, match="SDV_RAW_HOOPR_NBA_STATS_RAW"):
        raw_read(REPO, REL)


def test_http_mode_ignores_the_checkout(tmp_path, monkeypatch, host):
    _put(tmp_path / REPO, REL, b"local")
    host.files[f"{BASE}/{REL}"] = PLAIN
    monkeypatch.setenv("SDV_RAW_ROOT", str(tmp_path))
    monkeypatch.setenv("SDV_RAW_MODE", "http")
    assert raw_read(REPO, REL) == PLAIN
    assert raw_checkout(REPO) is None


def test_an_unknown_mode_is_refused(monkeypatch):
    monkeypatch.setenv("SDV_RAW_MODE", "local")
    with pytest.raises(ValueError, match="local-strict"):
        raw_read(REPO, REL)


def test_absent_is_none_and_a_refusal_is_not(host):
    assert raw_read(REPO, REL) is None
    assert raw_read_json(REPO, REL) is None
    host.files[f"{BASE}/{REL}.gz"] = 429
    with pytest.raises(AssetFetchError, match="429"):
        raw_read(REPO, REL)


def test_damaged_gzip_is_an_error(host):
    host.files[f"{BASE}/{REL}.gz"] = GZ[:200]
    with pytest.raises(ValueError, match="damaged gzip"):
        raw_read(REPO, REL)


def test_a_sweep_over_plain_files_asks_once_per_game(host):
    games = [REL.replace(GAME, f"00225005{i}") for i in (95, 96, 97)]
    host.files.update({f"{BASE}/{g}": PLAIN for g in games})
    for game in games:
        assert raw_read(REPO, game) == PLAIN
    assert host.asked == [f"{BASE}/{games[0]}.gz", *(f"{BASE}/{g}" for g in games)]


# --------------------------------------------------------------------------- the NBA store reads through it


def _never():
    raise AssertionError("the capture is in the store")


@pytest.mark.parametrize(("suffix", "data"), [("", PLAIN), (".gz", GZ)])
def test_the_nba_store_reads_either_form_from_disk_and_url(tmp_path, monkeypatch, suffix, data):
    name = f"gamerotation/2026/{GAME}.json{suffix}"
    _put(tmp_path, name, data)
    want = json.loads(PLAIN)
    assert npo._through_raw_store("gamerotation", GAME, _never, store_dir=str(tmp_path), readonly=True) == want
    frame = npo.nba_raw_store_season_frame("gamerotation", 2026, GAME, raw_store_dir=str(tmp_path))
    assert frame is not None and frame.height > 0

    import requests

    def get(url, **_kwargs):
        hit = url == f"https://cdn/x/{name}"
        return type("Resp", (), {"status_code": 200 if hit else 404, "content": data})()

    monkeypatch.setattr(requests, "get", get)
    assert npo._through_raw_store("gamerotation", GAME, _never, store_dir="https://cdn/x/") == want


def test_a_damaged_store_file_is_fetched_again(tmp_path):
    _put(tmp_path, f"gamerotation/2026/{GAME}.json.gz", GZ[:200])
    want = json.loads(PLAIN)
    assert npo._through_raw_store("gamerotation", GAME, lambda: want, store_dir=str(tmp_path)) == want
    assert json.loads((tmp_path / f"gamerotation/2026/{GAME}.json").read_text()) == want


# --------------------------------------------------------------------------- the checkout a build reads


def _git(cwd: Path, *args: str) -> str:
    ident = ["-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"]
    return subprocess.run(["git", *ident, *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


def _commit(repo: Path, name: str) -> str:
    _put(repo, name, GZ)
    _git(repo, "add", name)
    _git(repo, "commit", "-q", "-m", name)
    return _git(repo, "rev-parse", "HEAD")


@pytest.fixture
def checkouts(tmp_path, monkeypatch):
    """GitHub's copy, and a server's checkout of it."""
    monkeypatch.setattr(raw_source, "_PULL_LOCK", tmp_path / "pull.lock")
    origin = tmp_path / "origin"
    origin.mkdir()
    _git(origin, "init", "-q", "-b", "main")
    _commit(origin, "a.json.gz")
    root = tmp_path / "root"
    root.mkdir()
    _git(root, "clone", "-q", str(origin), REPO)
    monkeypatch.setenv("SDV_RAW_ROOT", str(root))
    return origin, root / REPO


def test_pull_lock_matches_the_platform(tmp_path, monkeypatch):
    """The sweep must wait for a reader, even when the reader exits through an exception."""
    lock = tmp_path / "sweep.lock"
    monkeypatch.setattr(raw_source, "_PULL_LOCK", lock)
    if sys.platform == "win32":
        with raw_source._pull_lock():
            assert not lock.exists()
        return

    # A separate process uses the same OS lock as the production sweep. A
    # nonblocking attempt avoids timing assumptions and hanging on a regression.
    probe = """
import fcntl, sys
with open(sys.argv[1], 'a') as handle:
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        sys.exit(23)
"""

    def try_sweep():
        return subprocess.run([sys.executable, "-c", probe, str(lock)], timeout=15, check=False).returncode

    lock.write_bytes(GZ)
    with pytest.raises(RuntimeError, match="reader failed"):
        with raw_source._pull_lock():
            assert try_sweep() == 23
            raise RuntimeError("reader failed")
    assert try_sweep() == 0
    assert lock.read_bytes() == GZ


def test_a_checkout_that_is_behind_is_pulled(checkouts):
    origin, _ = checkouts
    head = _commit(origin, "b.json.gz")
    found = raw_checkout(REPO)
    assert found is not None and (found.head, found.ahead) == (head, 0)
    assert raw_read(REPO, "b.json") == PLAIN


def test_a_checkout_that_is_ahead_is_read_as_it_is(checkouts):
    _, local = checkouts
    head = _commit(local, "c.json.gz")
    found = raw_checkout(REPO)
    assert found is not None and (found.head, found.ahead) == (head, 1)


def test_a_checkout_that_cannot_fast_forward_stops_the_build(checkouts):
    origin, local = checkouts
    _commit(origin, "b.json.gz")
    head = _commit(local, "c.json.gz")
    with pytest.raises(RuntimeError, match="merge failed"):
        raw_checkout(REPO)
    assert _git(local, "rev-parse", "HEAD") == head


@pytest.mark.skipif(os.environ.get("SDV_PY_LIVE_TESTS") != "1", reason="SDV_PY_LIVE_TESTS=1 reads GitHub")
@pytest.mark.parametrize(
    ("repo", "rel"),
    [
        ("hoopR-nba-stats-raw", REL),
        ("ncaa-mbb-hoops-raw", "mbb/json/10039.json"),  # committed as .json.gz
    ],
)
def test_live_and_local_reads_agree(tmp_path, monkeypatch, repo, rel):
    live = raw_read(repo, rel)
    assert live and json.loads(live)
    _put(tmp_path / repo, rel + ".gz", gzip.compress(live))
    monkeypatch.setenv("SDV_RAW_ROOT", str(tmp_path))
    monkeypatch.setenv("SDV_RAW_MODE", "local-strict")
    assert raw_read(repo, rel) == live
