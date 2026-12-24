"""Atomic archive writes using captured ESPN replies."""

import json
import os
import stat
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from sportsdataverse.scrape.espn import persist

FIX = Path(__file__).resolve().parents[1] / "fixtures/espn"


def capture(name):
    return json.loads((FIX / f"athlete_{name}_nba.json").read_bytes())


def test_replace_failure_only_removes_writers_own_file(tmp_path, monkeypatch):
    path = tmp_path / "game.json"
    old = capture("bio")
    new = capture("core")
    persist.write_payload(path, old)
    unrelated = tmp_path / "game.json.tmp"
    unrelated.write_bytes(path.read_bytes())

    def fail(src, dst):
        assert src.parent == dst.parent == tmp_path
        assert json.loads(src.read_bytes()) == new
        raise OSError("replace failed")

    monkeypatch.setattr(persist.os, "replace", fail)
    with pytest.raises(OSError, match="replace failed"):
        persist.write_payload(path, new)
    assert set(tmp_path.iterdir()) == {path, unrelated}
    assert path.read_bytes() == unrelated.read_bytes()
    assert json.loads(path.read_bytes()) == old


def test_existing_temp_collision_preserves_owner(tmp_path, monkeypatch):
    token = persist.uuid4()
    monkeypatch.setattr(persist, "uuid4", lambda: token)
    owned = tmp_path / f".{token.hex}.tmp"
    data = (FIX / "athlete_bio_nba.json").read_bytes()
    owned.write_bytes(data)
    with pytest.raises(FileExistsError):
        persist.write_payload(tmp_path / "game.json", capture("core"))
    assert owned.read_bytes() == data


def test_concurrent_writers_publish_complete_files(tmp_path, monkeypatch):
    path = tmp_path / "game.json"
    payloads = [capture("bio"), capture("core")]
    ready = threading.Barrier(2, timeout=30)
    replace = os.replace
    staged = {}

    def publish(src, dst):
        if src not in staged:
            staged[src] = json.loads(src.read_bytes())
            ready.wait()
        replace(src, dst)

    monkeypatch.setattr(persist.os, "replace", publish)
    with ThreadPoolExecutor(max_workers=2) as pool:
        jobs = [pool.submit(persist.write_payload, path, payload) for payload in payloads]
        assert all(job.result() for job in jobs)
    assert len(staged) == 2 and all(p in staged.values() for p in payloads)
    assert json.loads(path.read_bytes()) in payloads
    assert list(tmp_path.iterdir()) == [path]


def test_preserves_creation_and_replacement_modes(tmp_path):
    path = tmp_path / "game.json"
    control = tmp_path / "control"
    control.touch()
    persist.write_payload(path, capture("bio"))
    assert stat.S_IMODE(path.stat().st_mode) == stat.S_IMODE(control.stat().st_mode)
    path.chmod(0o640)
    before = stat.S_IMODE(path.stat().st_mode)
    persist.write_payload(path, capture("core"))
    assert stat.S_IMODE(path.stat().st_mode) == before


def test_partial_write_is_removed(tmp_path, monkeypatch):
    path = tmp_path / "game.json"
    original = capture("bio")
    persist.write_payload(path, original)
    open_file = Path.open

    def fail_write(self, mode, *args, **kwargs):
        stream = open_file(self, mode, *args, **kwargs)
        if mode == "x":
            write = stream.write

            def partial(text):
                write(text[:20])
                raise OSError("disk full")

            stream.write = partial
        return stream

    monkeypatch.setattr(Path, "open", fail_write)
    with pytest.raises(OSError, match="disk full"):
        persist.write_payload(path, capture("core"))
    assert list(tmp_path.iterdir()) == [path]
    assert json.loads(path.read_bytes()) == original


@pytest.mark.skipif(os.name != "nt", reason="Windows read-only destinations reject replacement")
def test_read_only_error_leaves_no_temporary_file(tmp_path):
    path = tmp_path / "game.json"
    original = capture("bio")
    persist.write_payload(path, original)
    path.chmod(stat.S_IREAD)
    try:
        with pytest.raises(PermissionError):
            persist.write_payload(path, capture("core"))
        assert list(tmp_path.iterdir()) == [path]
        assert json.loads(path.read_bytes()) == original
    finally:
        path.chmod(stat.S_IWRITE)
