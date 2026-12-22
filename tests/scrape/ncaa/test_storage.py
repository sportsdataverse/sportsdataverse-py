"""Exercise the NCAA filesystem protocol with captured HTML, independent of site availability."""

from __future__ import annotations

import json
import multiprocessing
import shutil
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event
from pathlib import Path
from unittest.mock import patch

import pytest

from sportsdataverse.scrape.ncaa import _storage, bundle, pages, parse

_PATH = "reports/attendance?id=5"
_MARKER = "<title>NCAA Statistics</title>"  # the storage payload is a captured roster
_FIXTURES = Path(__file__).resolve().parents[2] / "fixtures"


def _html():
    # Only the storage layer sees this payload. The report parser is not involved.
    return (_FIXTURES / "bb_coach_seasons/ncaa_tree/mbb/rosters/html/2018/110938.html").read_text(encoding="utf-8")


def _capture(out, positive, ready, release, results):
    def response(*args):
        ready.set()
        assert release.wait(90)
        return ("page", _html()) if positive else ("no_page", "")

    with patch.object(pages, "_ask_page", response), patch.object(pages, "_marker", return_value=_MARKER):
        results.put(pages.capture_pages([_PATH], out=out, fetcher_factory=object))


@pytest.mark.parametrize("page_first", [True, False])
def test_both_fetches_start_before_either_publishes(tmp_path, page_first):
    ctx = multiprocessing.get_context("spawn")
    results = ctx.Queue()
    workers = []
    try:
        for positive in (page_first, not page_first):
            ready, release = ctx.Event(), ctx.Event()
            worker = ctx.Process(target=_capture, args=(tmp_path, positive, ready, release, results))
            worker.start()
            workers.append((worker, ready, release))
        assert all(ready.wait(90) for _, ready, _ in workers)
        for i, (worker, _, release) in enumerate(workers):
            release.set()
            counts = results.get(timeout=90)
            worker.join(90)
            assert worker.exitcode == 0
            outcome = ("captured", "skipped") if page_first else ("unavailable", "captured")
            assert counts[outcome[i]] == 1 and sum(counts.values()) == 1
        assert pages.stored_page(tmp_path, _PATH) == _html()
        assert (
            pages.capture_pages([_PATH], out=tmp_path, fetcher_factory=lambda: pytest.fail("refetched"))["skipped"] == 1
        )
    finally:
        for worker, _, release in workers:
            release.set()
            worker.join(5)
            if worker.is_alive():
                worker.terminate()
                worker.join()
        results.close()


def test_stale_damage_report_cannot_delete_replacement(tmp_path, monkeypatch):
    file = pages.page_file(tmp_path, _PATH)
    pages._store(file, _html())
    file.write_bytes(file.read_bytes()[:-4])
    read = pages._read_page

    def repair_after_read(path):
        monkeypatch.setattr(pages, "_read_page", read)
        try:
            return read(path)
        finally:
            pages._store(path, _html())

    monkeypatch.setattr(pages, "_read_page", repair_after_read)
    assert pages.stored_page(tmp_path, _PATH) == _html()
    assert pages.stored_page(tmp_path, _PATH) == _html()


def test_failed_publication_keeps_previous_file(tmp_path, monkeypatch):
    file = pages.page_file(tmp_path, _PATH)
    pages._store(file, _html())
    with monkeypatch.context() as mp:
        mp.setattr(pages.os, "replace", lambda *_: (_ for _ in ()).throw(OSError("interrupted")))
        with pytest.raises(OSError, match="interrupted"):
            pages._store(file, _html())
    assert pages.stored_page(tmp_path, _PATH) == _html()
    assert not list(file.parent.glob("*.tmp"))


def test_retry_only_explicitly_selected_empty_capture(tmp_path, monkeypatch):
    file = pages.page_file(tmp_path, _PATH)
    pages._store(file, "")
    monkeypatch.setattr(pages, "_marker", lambda _: _MARKER)
    monkeypatch.setattr(pages, "_ask_page", lambda *_: ("page", _html()))
    assert list(pages.empty_pages([_PATH], out=tmp_path)) == [_PATH]
    assert pages.capture_pages([_PATH], out=tmp_path, fetcher_factory=object)["skipped"] == 1
    assert pages.capture_pages([_PATH], out=tmp_path, fetcher_factory=object, retry_empty=True)["captured"] == 1
    assert pages.stored_page(tmp_path, _PATH) == _html()
    assert not list(pages.empty_pages([_PATH], out=tmp_path))


def test_contest_writers_finish_staging_before_either_publishes(tmp_path, monkeypatch):
    # Hold the writers at the publication boundary, not at the start of the fetch.
    gate = Barrier(2, timeout=30)
    publish = _storage.publish
    names = []

    def overlap(tmp, path):
        names.append(tmp)
        gate.wait()
        publish(tmp, path)

    monkeypatch.setattr(_storage, "publish", overlap)
    captured = {
        tab: (_FIXTURES / f"cfb_ncaa/mfb_{tab}_5362283.html").read_text(encoding="utf8")
        for tab in ("box_score", "individual_stats")
    }

    def write(stamp):
        return bundle.write_bundle(tmp_path, "cfb", "2025", "5362283", captured, {}, stamp)

    with ThreadPoolExecutor(2) as pool:
        a, b = pool.map(write, ("first", "second"))
    assert a == b and len(set(names)) == 2
    assert bundle.read_bundle(a)["pages"] == captured
    assert not list(a.parent.glob("*.tmp"))


def test_interrupted_output_never_publishes_a_partial_file(tmp_path):
    path = tmp_path / "capture.html"
    path.write_text(_html(), encoding="utf8")
    with pytest.raises(OSError, match="interrupted"):
        with _storage.atomic_output(path) as tmp:
            tmp.write_text(_html()[:400], encoding="utf8")
            raise OSError("interrupted")
    assert not tmp.exists()
    assert path.read_text(encoding="utf8") == _html()


@pytest.mark.parametrize("delayed", ["enrich", "full"])
def test_conversion_while_a_plain_write_is_staged(tmp_path, monkeypatch, delayed):
    cid = "6607592"
    root = _FIXTURES / "ncaa/mbb_raw"
    raw = root / f"mbb/raw/2027/{cid}.json.gz"
    capture = bundle.read_bundle(raw)
    record = parse.parse_bundle(capture, league="mbb", root=tmp_path)
    enriched = parse.parse_bundle(capture, league="mbb", root=root)
    assert all(shot["shooter_player_id"] is None for shot in record["shots"])
    assert all(shot["shooter_player_id"] for shot in enriched["shots"])
    plain = parse.write_parsed(tmp_path, "mbb", cid, record)
    staged, resume = Event(), Event()
    lock = parse.page_lock

    def pause_first_writer(path):
        if not staged.is_set():
            staged.set()
            assert resume.wait(30)
        return lock(path)

    monkeypatch.setattr(parse, "page_lock", pause_first_writer)
    with ThreadPoolExecutor(max_workers=1) as pool:
        if delayed == "enrich":
            for kind in ("rosters", "teams"):
                shutil.copytree(root / "mbb" / kind, tmp_path / "mbb" / kind)
            from sportsdataverse.scrape.ncaa import identity

            identity.load_roster_index.cache_clear()
            identity.load_team_index.cache_clear()
            job = pool.submit(parse._reenrich, tmp_path, "mbb", raw, float("inf"))
        else:
            job = pool.submit(parse.write_parsed, tmp_path, "mbb", cid, record)
        try:
            assert staged.wait(30)
            packed = parse.write_parsed(
                tmp_path, "mbb", cid, record if delayed == "enrich" else enriched, compress=True
            )
        finally:
            resume.set()
        if delayed == "full":
            with pytest.raises(FileExistsError, match="changed during publication"):
                job.result()
        else:
            assert job.result() is True

    assert list(packed.parent.iterdir()) == [packed]
    actual = json.loads(parse.read_parsed_text(packed))
    assert len(actual["shots"]) == 124
    assert all(shot["shooter_player_id"] for shot in actual["shots"])
    assert actual == json.loads(json.dumps(enriched))


def test_two_good_captures_publish_complete_pages(tmp_path, monkeypatch):
    file = pages.page_file(tmp_path, _PATH)
    assert pages.stored_page(tmp_path, _PATH) is None
    gate = Barrier(2, timeout=30)
    lock = pages.page_lock

    def wait_for_both_writers(path):
        gate.wait()
        return lock(path)

    monkeypatch.setattr(pages, "page_lock", wait_for_both_writers)
    captures = [_html(), (_FIXTURES / "cfb_ncaa/mfb_box_score_5362283.html").read_text(encoding="utf8")]
    with ThreadPoolExecutor(max_workers=2) as pool:
        assert list(pool.map(lambda html: pages._store(file, html), captures)) == [True, True]
    assert pages.stored_page(tmp_path, _PATH) in captures
    assert not list(file.parent.glob("*.tmp"))


def test_failed_compression_leaves_readable_plain_record(tmp_path, monkeypatch):
    cid = "6607592"
    capture = bundle.read_bundle(_FIXTURES / f"ncaa/mbb_raw/mbb/raw/2027/{cid}.json.gz")
    record = parse.parse_bundle(capture, league="mbb", root=tmp_path)
    plain = parse.write_parsed(tmp_path, "mbb", cid, record)
    original = plain.read_bytes()

    def fail(tmp, path):
        raise OSError("interrupted")

    monkeypatch.setattr(parse, "publish", fail)
    with pytest.raises(OSError, match="interrupted"):
        parse.write_parsed(tmp_path, "mbb", cid, record, compress=True)
    assert list(plain.parent.iterdir()) == [plain]
    assert plain.read_bytes() == original


def test_reenrich_rechecks_new_record_age_before_using_cached_ids(tmp_path, monkeypatch):
    cid = "6607592"
    root = _FIXTURES / "ncaa/mbb_raw"
    raw = root / f"mbb/raw/2027/{cid}.json.gz"
    capture = bundle.read_bundle(raw)
    record = parse.parse_bundle(capture, league="mbb", root=tmp_path)
    enriched = parse.parse_bundle(capture, league="mbb", root=root)
    plain = parse.write_parsed(tmp_path, "mbb", cid, record)
    parse.os.utime(plain, (1, 1))
    calls = []

    def concurrent_parse(parsed, **kwargs):
        calls.append(True)
        packed = parse.write_parsed(tmp_path, "mbb", cid, enriched, compress=True)
        parse.os.utime(packed, (42, 42))
        parsed.update(enriched)

    monkeypatch.setattr(parse, "enrich_parsed", concurrent_parse)
    assert not parse._reenrich(tmp_path, "mbb", raw, 2)
    assert calls == [True]
    assert plain.with_suffix(".json.gz").stat().st_mtime == 42
    assert json.loads(parse.read_parsed_text(plain)) == json.loads(json.dumps(enriched))
