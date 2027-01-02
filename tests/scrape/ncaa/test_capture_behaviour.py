"""Behavior of the NCAA capture loop ``capture_contests`` (B-M36) and the stage entry points (B-L30).

The clean pages are the three real pages of the committed 2015 WBB producer bundle; the page
that did not clear is the real Akamai "Access Denied" answer stats.ncaa.org gives a client that
has not solved the challenge (``tests/fixtures/ncaa/capture/``). No network: the fetcher is a
stub serving those bodies.
"""

from __future__ import annotations

import json
import os
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Dict, List

import pytest

from sportsdataverse.errors import AssetFetchError, NoDataError, NotAvailableYetError
from sportsdataverse.mbb.mbb_ncaa_fetch import _PageServerError, cached_path
from sportsdataverse.scrape.ncaa import capture, discover, rosters
from sportsdataverse.scrape.ncaa.bundle import bundle_path, read_bundle, read_bundle_with_tabs, tab_tree, write_bundle

FIX = Path(__file__).resolve().parents[2] / "fixtures" / "ncaa"
CLEAN: Dict[str, str] = read_bundle(FIX / "wbb_raw" / "wbb" / "raw" / "2015" / "385627.json.gz")["pages"]
DENIED = (FIX / "capture" / "access_denied_box_score_385627.html").read_text(encoding="utf-8")


def _pages(clean: bool) -> Dict[str, str]:
    return dict(CLEAN) if clean else {**CLEAN, "box_score": DENIED}


class _Script:
    """A fetch_pages_fn answering contest i with plan[i]: True (clean), False (denied) or an exception."""

    def __init__(self, plan: List[object]):
        self.plan = plan
        self.fetched: List[str] = []

    def __call__(self, fetcher, contest_id: str) -> Dict[str, str]:
        step = self.plan[len(self.fetched)]
        self.fetched.append(contest_id)
        if isinstance(step, Exception):
            raise step
        return _pages(bool(step))


def _written(root: Path) -> List[str]:
    return sorted(p.name for p in root.rglob("*.json.gz"))


def test_concurrent_capture_counts_only_one_publication(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    both_fetching = Barrier(2, timeout=20)

    def fetch(_session, contest_id):
        assert contest_id == "385627"
        both_fetching.wait()
        return CLEAN

    def capture_chunk():
        return capture.capture_contests(
            ["385627"], 2015, league="wbb", root=tmp_path, fetch_pages_fn=fetch, max_contests=1
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        workers = [pool.submit(capture_chunk) for _ in range(2)]
        results = [worker.result() for worker in workers]
    assert sorted((r["captured"], r["skipped"]) for r in results) == [(0, 1), (1, 0)]
    assert _written(tmp_path) == ["385627.json.gz"]
    assert read_bundle(bundle_path(tmp_path, "wbb", "2015", "385627"))["pages"] == CLEAN
    assert not list(tmp_path.rglob("*.tmp"))


def test_interrupted_capture_does_not_leave_a_resume_marker(tmp_path, monkeypatch):
    from sportsdataverse.scrape.ncaa import _storage

    def interrupt(tmp, path):
        assert read_bundle(tmp)["pages"] == CLEAN
        raise OSError("interrupted before publication")

    def run():
        return capture.capture_contests(["385627"], 2015, league="wbb", root=tmp_path, fetch_pages_fn=_Script([True]))

    with monkeypatch.context() as patch:
        patch.setattr(_storage, "publish", interrupt)
        with pytest.raises(OSError, match="interrupted"):
            run()
    assert not _written(tmp_path)
    assert not list(tmp_path.rglob("*.tmp"))
    assert run()["captured"] == 1


def test_clean_pages_write_the_bundle(tmp_path):
    fetch = _Script([True])
    counts = capture.capture_contests(["385627"], 2015, league="wbb", root=tmp_path, fetch_pages_fn=fetch)
    assert counts == {"captured": 1, "skipped": 0, "failed": 0, "not_ready": 0}
    written = read_bundle(bundle_path(tmp_path, "wbb", "2015", "385627"))
    assert written["pages"] == CLEAN
    assert written["urls"]["box_score"] == "https://stats.ncaa.org/contests/385627/box_score"
    # a second run skips the captured contest without fetching it
    again = _Script([])
    assert capture.capture_contests(["385627"], 2015, league="wbb", root=tmp_path, fetch_pages_fn=again) == {
        "captured": 0,
        "skipped": 1,
        "failed": 0,
        "not_ready": 0,
    }
    assert again.fetched == []


def test_a_page_that_did_not_clear_writes_nothing(tmp_path):
    counts = capture.capture_contests(["385627"], 2015, league="wbb", root=tmp_path, fetch_pages_fn=_Script([False]))
    assert counts == {"captured": 0, "skipped": 0, "failed": 1, "not_ready": 0}
    assert _written(tmp_path) == []


def test_soft_ban_stops_after_consecutive_failures(tmp_path):
    fetch = _Script([False] * 5)
    with pytest.raises(SystemExit, match="SOFT-BAN: capture halted after 3 consecutive challenge failures"):
        capture.capture_contests(
            ["1", "2", "3", "4", "5"],
            2015,
            league="wbb",
            root=tmp_path,
            fetch_pages_fn=fetch,
            max_consecutive_failures=3,
        )
    assert fetch.fetched == ["1", "2", "3"]  # stops at the third, never digs the ban deeper
    assert _written(tmp_path) == []


def test_a_clean_page_resets_the_soft_ban_counter(tmp_path):
    fetch = _Script([False, True, False])
    counts = capture.capture_contests(
        ["1", "2", "3"], 2015, league="wbb", root=tmp_path, fetch_pages_fn=fetch, max_consecutive_failures=2
    )
    assert counts == {"captured": 1, "skipped": 0, "failed": 2, "not_ready": 0}
    assert _written(tmp_path) == ["2.json.gz"]


def test_ban_suspect_is_a_hard_stop(tmp_path):
    fetch = _Script([True, AssetFetchError("proxy pool exhausted"), True])
    with pytest.raises(SystemExit, match="BAN-SUSPECT: capture halted at contest_id=2"):
        capture.capture_contests(["1", "2", "3"], 2015, league="wbb", root=tmp_path, fetch_pages_fn=fetch)
    assert fetch.fetched == ["1", "2"]
    assert _written(tmp_path) == ["1.json.gz"]


def test_vocabulary_a_404_contest_is_counted_failed_and_the_run_goes_on(tmp_path):
    fetch = _Script([NoDataError("stats.ncaa.org has no page (HTTP 404)"), True])
    counts = capture.capture_contests(["1", "2"], 2015, league="wbb", root=tmp_path, fetch_pages_fn=fetch)
    assert counts == {"captured": 1, "skipped": 0, "failed": 1, "not_ready": 0}
    assert _written(tmp_path) == ["2.json.gz"]


def test_a_contest_whose_page_errors_is_counted_failed_and_the_run_goes_on(tmp_path):
    from sportsdataverse.mbb.mbb_ncaa_fetch import _PageServerError

    fetch = _Script([_PageServerError("stats.ncaa.org answered HTTP 500 on 3 proxies"), True])
    counts = capture.capture_contests(["1", "2"], 2015, league="wbb", root=tmp_path, fetch_pages_fn=fetch)
    assert counts == {"captured": 1, "skipped": 0, "failed": 1, "not_ready": 0}
    assert _written(tmp_path) == ["2.json.gz"]


def test_vocabulary_a_bug_is_not_reported_as_a_ban(tmp_path):
    fetch = _Script([RuntimeError("a parser bug")])
    with pytest.raises(RuntimeError, match="a parser bug"):
        capture.capture_contests(["1"], 2015, league="wbb", root=tmp_path, fetch_pages_fn=fetch)


@pytest.mark.parametrize(
    ("error", "calls"),
    [(AssetFetchError("pool exhausted"), 3), (NoDataError("HTTP 404"), 1)],
    ids=["failed-fetch-retried", "404-not-retried"],
)
def test_vocabulary_team_sweeps_skip_a_failed_team(tmp_path, error, calls):
    seen: List[str] = []

    def fetch(arg):
        seen.append(str(arg))
        raise error

    df = discover.discover_season(2015, league="wbb", fetch_fn=fetch, team_ids=[7], root=None)
    assert df.height == 0 and seen == ["7"] * calls
    seen.clear()
    assert rosters.capture_rosters(2015, league="wbb", root=tmp_path, fetch_fn=fetch, team_ids=[7]) == (0, 0, 1)
    assert seen == ["teams/7/roster"] * calls


@pytest.mark.parametrize(
    ("error", "aborts"),
    [(NoDataError("HTTP 404"), False), (AssetFetchError("pool exhausted"), True)],
    ids=["404s-are-not-ban-suspect", "failed-fetches-are"],
)
def test_vocabulary_404_teams_never_trip_the_ban_suspect_abort(tmp_path, error, aborts):
    """R4.5-1: six 404s in a row are six missing pages, not a ban (the capture stage's rule)."""

    def fetch(arg):
        raise error

    teams = list(range(1, 7))  # one more than _MAX_CONSECUTIVE_TEAM_FAILURES
    if aborts:
        with pytest.raises(RuntimeError, match="consecutive teams failed"):
            discover.discover_season(2015, league="wbb", fetch_fn=fetch, team_ids=teams, root=None)
        with pytest.raises(RuntimeError, match="consecutive team failures"):
            rosters.capture_rosters(2015, league="wbb", root=tmp_path, fetch_fn=fetch, team_ids=teams)
    else:
        assert discover.discover_season(2015, league="wbb", fetch_fn=fetch, team_ids=teams, root=None).height == 0
        assert rosters.capture_rosters(2015, league="wbb", root=tmp_path, fetch_fn=fetch, team_ids=teams) == (0, 0, 6)


def test_vocabulary_a_404_team_does_not_reset_the_ban_suspect_count(tmp_path):
    """R4.5-3: four failed teams, a 404, then one more failure is still five failures in a row."""

    def fetch(arg):
        team = int(str(arg).split("/")[1]) if "/" in str(arg) else int(arg)
        if team == 5:
            raise NoDataError("HTTP 404")
        raise AssetFetchError("pool exhausted")

    teams = [1, 2, 3, 4, 5, 6]
    with pytest.raises(RuntimeError, match="5 consecutive teams failed"):
        discover.discover_season(2015, league="wbb", fetch_fn=fetch, team_ids=teams, root=None)
    with pytest.raises(RuntimeError, match="5 consecutive team failures"):
        rosters.capture_rosters(2015, league="wbb", root=tmp_path, fetch_fn=fetch, team_ids=teams)


def test_vocabulary_team_sweeps_do_not_swallow_a_bug(tmp_path):
    def fetch(arg):
        raise RuntimeError("a parser bug")

    with pytest.raises(RuntimeError, match="a parser bug"):
        discover.discover_season(2015, league="wbb", fetch_fn=fetch, team_ids=[7], root=None)
    with pytest.raises(RuntimeError, match="a parser bug"):
        rosters.capture_rosters(2015, league="wbb", root=tmp_path, fetch_fn=fetch, team_ids=[7])


ILLINOIS = 609554  # 2025-26 men's roster page, captured twice: July 13 and August 1, 2026
ROSTER_JUL = (FIX / "bigballr" / "html" / "roster_609554.html").read_text(encoding="utf-8")
ROSTER_AUG = (FIX / "capture" / "roster_609554_20260801.html").read_text(encoding="utf-8")


def _saved_roster(root: Path, captured_at: str) -> Dict[str, Path]:
    """Capture the July page into *root*, dated *captured_at*; the files a refresh may replace."""
    counts = rosters.capture_rosters(2026, league="mbb", root=root, fetch_fn=lambda p: ROSTER_JUL, team_ids=[ILLINOIS])
    assert counts == (1, 0, 0)
    paths = {
        "html": root / "mbb" / "rosters" / "html" / "2026" / f"{ILLINOIS}.html",
        "json": root / "mbb" / "rosters" / "json" / "2026" / f"{ILLINOIS}.json",
        "payload": root / "mbb" / "team_rosters" / "2026" / f"{ILLINOIS}.json",
    }
    payload = json.loads(paths["payload"].read_text(encoding="utf-8"))
    paths["payload"].write_text(json.dumps({**payload, "captured_at": captured_at}), encoding="utf-8")
    return paths


def test_roster_refresh_replaces_only_pages_older_than_the_date(tmp_path):
    paths = _saved_roster(tmp_path, "2026-07-13T02:24:03")
    fetched: List[str] = []

    def fetch(path):
        fetched.append(path)
        return ROSTER_AUG

    def run(before):
        return rosters.capture_rosters(
            2026, league="mbb", root=tmp_path, fetch_fn=fetch, team_ids=[ILLINOIS], refresh_before=before
        )

    assert run(None) == (0, 1, 0)  # without a date a saved roster is never fetched again
    assert run(date(2026, 7, 13)) == (0, 1, 0)  # captured that day, so already fresh
    assert fetched == [] and paths["html"].read_text(encoding="utf-8") == ROSTER_JUL
    assert run(date(2026, 7, 14)) == (1, 0, 0)
    assert fetched == [f"teams/{ILLINOIS}/roster"]
    assert paths["html"].read_text(encoding="utf-8") == ROSTER_AUG
    assert len(json.loads(paths["payload"].read_text(encoding="utf-8"))["players"]) == 14
    assert run(date(2026, 7, 14)) == (0, 1, 0)  # a restarted refresh does not repeat the team
    assert len(fetched) == 1


@pytest.mark.parametrize("html_saved", [True, False], ids=["with-saved-html", "payload-only"])
def test_roster_refresh_keeps_the_saved_page_when_the_new_one_has_no_roster(tmp_path, html_saved):
    paths = _saved_roster(tmp_path, "2026-07-13T02:24:03")
    if not html_saved:  # a season captured before the rosters tree existed
        paths["html"].unlink()
    before = {k: p.read_bytes() for k, p in paths.items() if p.exists()}
    counts = rosters.capture_rosters(
        2026,
        league="mbb",
        root=tmp_path,
        fetch_fn=lambda p: DENIED,
        team_ids=[ILLINOIS],
        refresh_before=date(2026, 8, 1),
    )
    assert counts == (0, 0, 1)
    assert {k: p.read_bytes() for k, p in paths.items() if p.exists()} == before


def test_roster_refresh_keeps_the_saved_page_when_the_new_one_has_no_coach(tmp_path, caplog):
    """All 1,089 saved 2010 and 2026 pages checked have a coach card, so a page without one is a bad answer.

    None was found to use here: this is the real August page with its card's link to the coach taken out.
    """
    paths = _saved_roster(tmp_path, "2026-07-13T02:24:03")
    before = {k: p.read_bytes() for k, p in paths.items()}
    assert ROSTER_AUG.count('href="/people/42235') >= 1
    page = ROSTER_AUG.replace('href="/people/42235', 'href="/')
    counts = rosters.capture_rosters(
        2026,
        league="mbb",
        root=tmp_path,
        fetch_fn=lambda p: page,
        team_ids=[ILLINOIS],
        refresh_before=date(2026, 8, 1),
    )
    assert counts == (0, 0, 1) and "no coach card" in caplog.text
    assert {k: p.read_bytes() for k, p in paths.items()} == before


@pytest.mark.parametrize("error", [NoDataError("HTTP 404"), AssetFetchError("pool exhausted")], ids=["404", "failed"])
def test_roster_refresh_keeps_the_saved_page_when_the_fetch_fails(tmp_path, error):
    paths = _saved_roster(tmp_path, "2026-07-13T02:24:03")
    before = {k: p.read_bytes() for k, p in paths.items()}

    def fetch(path):
        raise error

    counts = rosters.capture_rosters(
        2026, league="mbb", root=tmp_path, fetch_fn=fetch, team_ids=[ILLINOIS], refresh_before=date(2026, 8, 1)
    )
    assert counts == (0, 0, 1)
    assert {k: p.read_bytes() for k, p in paths.items()} == before


def test_roster_refresh_skips_the_fetchers_page_cache(tmp_path, monkeypatch):
    """The fetcher answers from its cache first, so a refresh that did not force would rewrite the old page."""
    paths = _saved_roster(tmp_path, "2026-07-13T02:24:03")
    forced: List[bool] = []

    def fetch_html(path, *, force=False):
        forced.append(force)
        return ROSTER_AUG if force else ROSTER_JUL

    monkeypatch.delenv("NCAA_VENDOR", raising=False)
    monkeypatch.setattr(
        "sportsdataverse.mbb.mbb_ncaa_fetch.NcaaFetcher.with_browser",
        lambda *a, **k: SimpleNamespace(fetch_html=fetch_html),
    )
    counts = rosters.capture_rosters(
        2026, league="mbb", root=tmp_path, team_ids=[ILLINOIS], refresh_before=date(2026, 8, 1)
    )
    assert counts == (1, 0, 0) and forced == [True]
    assert paths["html"].read_text(encoding="utf-8") == ROSTER_AUG


def test_shards_are_disjoint_and_cover_every_contest():
    ids = [str(i) for i in range(10, 0, -1)]
    parts = [capture.shard(ids, i, 3) for i in range(3)]
    assert parts == [["1", "3", "6", "9"], ["10", "4", "7"], ["2", "5", "8"]]
    assert sorted(sum(parts, [])) == sorted(ids)


@pytest.mark.parametrize(
    ("login", "label"),
    [
        ("user-session-a1:pw", "new exit IP per browser launch"),
        ("user:pw_session-a1b2c3", "new exit IP per browser launch"),
        ("user:pw", "exit IP fixed per port"),
    ],
)
def test_the_log_says_whether_a_relaunch_changes_the_exit_ip(tmp_path, monkeypatch, caplog, login, label):
    from sportsdataverse.scrape.ncaa import canary

    (tmp_path / "canary_vendors.toml").write_text(
        f'[[vendor]]\nname = "v"\ntype = "proxy_patchright"\nproxies = ["http://{login}@gw.proxy.invalid:1"]\n',
        encoding="utf-8",
    )
    monkeypatch.setattr(canary, "build_fetcher", lambda vendor, cache_dir: object())
    with caplog.at_level("INFO"):
        capture._vendor_fetcher("v", tmp_path)
    assert label in caplog.text and "pw" not in caplog.text


def test_shard_rotation_starts_each_worker_on_its_own_sticky_proxy(tmp_path, monkeypatch):
    from sportsdataverse.scrape.ncaa import canary

    proxies = [f"http://user-session-old{i}:pw@gw.proxy.invalid:{7000 + i}" for i in range(4)]
    (tmp_path / "canary_vendors.toml").write_text(
        '[[vendor]]\nname = "sticky"\ntype = "proxy_patchright"\nproxies = ['
        + ", ".join(f'"{p}"' for p in proxies)
        + "]\n",
        encoding="utf-8",
    )
    built: List[List[str]] = []
    monkeypatch.setattr(canary, "build_fetcher", lambda vendor, cache_dir: built.append(vendor["proxies"]) or object())
    for i in range(2):
        capture._vendor_fetcher("sticky", tmp_path, shard_i=i, shard_n=2)
    first_ports = [p[0].rsplit(":", 1)[1] for p in built]
    assert first_ports == ["7000", "7002"]  # disjoint starting offsets, so no two workers share an IP
    for rotated in built:
        assert sorted(p.rsplit(":", 1)[1] for p in rotated) == ["7000", "7001", "7002", "7003"]


# --------------------------------------------------------------------------------------
# B-L30: each stage's `_main(league, root)` binds the producer's league and root
# --------------------------------------------------------------------------------------


def _record(store: Dict[str, object], name: str, result: object = None):
    def fn(*args, **kwargs):
        store[name] = (args, kwargs)
        return result

    return fn


def test_capture_main_binds_league_and_root(tmp_path, monkeypatch, capsys):
    seen: Dict[str, object] = {}
    monkeypatch.setattr(capture, "_select_pending", lambda master, season: seen.update(master=master) or ["9", "8"])
    monkeypatch.setattr(
        capture,
        "capture_contests",
        _record(seen, "capture", {"captured": 2, "skipped": 0, "failed": 0, "not_ready": 0}),
    )
    monkeypatch.setattr(sys, "argv", ["capture", "--season", "2015"])
    capture._main("wbb", str(tmp_path))
    assert seen["master"] == tmp_path / "wbb" / "schedule_master.parquet"
    args, kwargs = seen["capture"]
    assert args == (["8", "9"], 2015) and kwargs["league"] == "wbb" and kwargs["root"] == str(tmp_path)
    assert "captured=2 skipped=0 failed=0" in capsys.readouterr().out


def test_capture_main_pending_counts_bundles_on_disk(tmp_path, monkeypatch, capsys):
    # The master never marks a contest captured, so its "uncaptured" list includes bundles
    # already on disk; the reported backlog must not (2026-11-13: 691 shown, 196 real).
    monkeypatch.setattr(capture, "_select_pending", lambda master, season: ["1", "2", "3", "4"])
    monkeypatch.setattr(
        capture, "capture_contests", _record({}, "capture", {"captured": 0, "skipped": 0, "failed": 0, "not_ready": 0})
    )
    # shard 0 runs the officials refresh over the bundles on disk: keep the test offline
    monkeypatch.setattr(capture, "_refresh_officials_cli", lambda args: None)
    for cid in ("1", "3", "4"):
        write_bundle(tmp_path, "mbb", "2027", cid, {"play_by_play": "x"}, urls={}, captured_at="2026-11-13T00:00:00Z")
    monkeypatch.setattr(sys, "argv", ["capture", "--season", "2027", "--shard", "0/2"])
    capture._main("mbb", str(tmp_path))
    out = capsys.readouterr().out
    # shard 0/2 of sorted ["1","2","3","4"] is ["1","3"], both on disk: unchanged split, 0 to fetch
    assert "pending=1 (master uncaptured=4) shard=0/2 assigned=2 to_fetch=0" in out


def test_discover_main_binds_league_and_root(tmp_path, monkeypatch):
    import polars as pl

    from sportsdataverse.scrape.ncaa import discover

    seen: Dict[str, object] = {}
    monkeypatch.setattr(discover, "discover_season", _record(seen, "discover", pl.DataFrame({"contest_id": ["1"]})))
    monkeypatch.setattr(sys, "argv", ["discover", "--season", "2015"])
    discover._main("wbb", str(tmp_path))
    args, kwargs = seen["discover"]
    assert args == (2015,) and kwargs["league"] == "wbb" and kwargs["root"] == str(tmp_path)
    assert kwargs["write_master"] is True


def test_discover_main_scoreboard_needs_no_season_and_refuses_shards(tmp_path, monkeypatch, capsys):
    import polars as pl

    from sportsdataverse.scrape.ncaa import discover

    seen: Dict[str, object] = {}
    found = pl.DataFrame({"contest_id": ["1", "2"], "season": ["2027", "2027"]})
    monkeypatch.setattr(discover, "discover_dates", _record(seen, "dates", found))
    monkeypatch.setenv("NCAA_SCOREBOARD_LOOKBACK_DAYS", "x")  # a bad value falls back to the default
    monkeypatch.setattr(sys, "argv", ["discover", "--scoreboard", "--dates", "2026-11-02"])
    discover._main("mbb", str(tmp_path))
    args, kwargs = seen["dates"]
    assert args == (["2026-11-02"],) and kwargs["lookback_days"] == 3
    assert "{'2027': 2}" in capsys.readouterr().out

    monkeypatch.setattr(sys, "argv", ["discover", "--scoreboard", "--shard", "0/4"])
    with pytest.raises(SystemExit):
        discover._main("mbb", str(tmp_path))
    monkeypatch.setattr(sys, "argv", ["discover"])  # the team sweep still needs its season
    with pytest.raises(SystemExit):
        discover._main("mbb", str(tmp_path))


def test_rosters_main_binds_league_and_root(tmp_path, monkeypatch):
    from sportsdataverse.scrape.ncaa import rosters

    seen: Dict[str, object] = {}
    monkeypatch.setattr(rosters, "capture_rosters", _record(seen, "rosters", (1, 0, 0)))
    monkeypatch.setattr(sys, "argv", ["rosters", "--season", "2015"])
    rosters._main("wbb", str(tmp_path))
    args, kwargs = seen["rosters"]
    assert args == (2015,) and kwargs["league"] == "wbb" and kwargs["root"] == tmp_path
    assert kwargs["refresh_before"] is None

    monkeypatch.setattr(sys, "argv", ["rosters", "--season", "2026", "--refresh-before", "2026-08-01"])
    rosters._main("wbb", str(tmp_path))
    assert seen["rosters"][1]["refresh_before"] == date(2026, 8, 1)


def test_datasets_main_binds_league_and_root(tmp_path, monkeypatch):
    import polars as pl

    from sportsdataverse.scrape.ncaa import datasets

    seen: Dict[str, object] = {}
    monkeypatch.setattr(datasets, "rebuild_missing", _record(seen, "rebuild"))
    monkeypatch.setattr(datasets, "build_season_aggregate", _record(seen, "aggregate", pl.DataFrame({"x": [1]})))
    monkeypatch.setattr(datasets, "build_teams", _record(seen, "teams", pl.DataFrame({"x": [1, 2]})))
    monkeypatch.setattr(sys, "argv", ["datasets", "--season", "2015"])
    datasets._main("wbb", str(tmp_path))
    for name in ("rebuild", "aggregate", "teams"):
        _, kwargs = seen[name]
        assert kwargs["league"] == "wbb" and kwargs["root"] == str(tmp_path), name


def test_xwalk_main_binds_league_and_root(tmp_path, monkeypatch):
    from sportsdataverse.scrape.ncaa import espn_game_xwalk as xwalk

    seen: Dict[str, object] = {}
    monkeypatch.setattr(xwalk, "build_season_xwalk", _record(seen, "build", "frame"))
    monkeypatch.setattr(
        xwalk, "summarize", lambda frame: {"contests": 0, "unmatched": 0, **{m: 0 for m in xwalk.MATCH_METHODS}}
    )
    monkeypatch.setattr(sys, "argv", ["xwalk", "--seasons", "2015"])
    xwalk._main("wbb", str(tmp_path))
    assert seen["build"] == ((str(tmp_path), "wbb", 2015), {})


# --- not-ready contests, optional tabs, officials refresh (2026-11-03) ----------------------------

_BB = Path(__file__).resolve().parents[2] / "fixtures" / "mbb_ncaa"
OFFICIALS = (_BB / "bkb_officials_5722355.html").read_text(encoding="utf-8")
OFFICIALS_BLANK = (_BB / "bkb_officials_blank_6635843.html").read_text(encoding="utf-8")
TEAM_STATS = (_BB / "bkb_team_stats_5722355.html").read_text(encoding="utf-8")


def test_not_ready_contest_is_counted_apart_and_never_trips_the_soft_ban_guard(tmp_path):
    """A scheduled-but-unplayed contest answers "Box score not available": skip it, ask again next run."""
    plan = [NotAvailableYetError("not available")] * 3 + [True]
    counts = capture.capture_contests(
        ["1", "2", "3", "4"],
        2015,
        league="wbb",
        root=tmp_path,
        fetch_pages_fn=_Script(plan),
        max_consecutive_failures=2,
    )
    assert counts == {"captured": 1, "skipped": 0, "failed": 0, "not_ready": 3}
    assert _written(tmp_path) == ["4.json.gz"]


class _TabFetcher:
    """Serves the three core pages plus whatever optional tabs it is given; records every path."""

    def __init__(self, tabs: Dict[str, object]):
        self.tabs = tabs
        self.paths: List[str] = []

    def fetch_game_pbp(self, cid, force=False):
        return CLEAN["play_by_play"]

    def fetch_game_box(self, cid, force=False):
        return CLEAN["box_score"]

    def fetch_game_individual_stats(self, cid, force=False):
        return CLEAN["individual_stats"]

    def fetch_html(self, path, force=False):
        self.paths.append(path)
        body = self.tabs[path.rsplit("/", 1)[1]]
        if isinstance(body, Exception):
            raise body
        return body


def test_optional_tabs_are_captured_with_the_bundle(tmp_path):
    f = _TabFetcher({"team_stats": TEAM_STATS, "officials": OFFICIALS})
    capture.capture_contests(["385627"], 2015, league="wbb", root=tmp_path, fetcher=f)
    b = read_bundle(bundle_path(tmp_path, "wbb", "2015", "385627"))
    assert set(b["pages"]) == {"play_by_play", "box_score", "individual_stats", "team_stats", "officials"}
    assert b["urls"]["officials"] == "https://stats.ncaa.org/contests/385627/officials"
    assert f.paths == ["contests/385627/team_stats", "contests/385627/officials"]


def test_a_missing_optional_tab_does_not_block_the_bundle(tmp_path):
    f = _TabFetcher({"team_stats": TEAM_STATS, "officials": NoDataError("404")})
    counts = capture.capture_contests(["385627"], 2015, league="wbb", root=tmp_path, fetcher=f)
    assert counts["captured"] == 1
    b = read_bundle(bundle_path(tmp_path, "wbb", "2015", "385627"))
    assert "officials" not in b["pages"] and "officials" not in b["urls"]


def _bundle_with_officials(root: Path, cid: str, officials: str) -> Path:
    return write_bundle(root, "mbb", "2027", cid, pages={**CLEAN, "officials": officials},
                        urls={"officials": "u"}, captured_at="2026-11-03T08:00:00+00:00")  # fmt: skip


def test_refresh_officials_fills_a_blank_crew(tmp_path):
    _bundle_with_officials(tmp_path, "6635843", OFFICIALS_BLANK)
    _bundle_with_officials(tmp_path, "5722355", OFFICIALS)  # already has its crew: never re-fetched
    f = _TabFetcher({"officials": OFFICIALS})
    counts = capture.refresh_officials(2027, league="mbb", root=tmp_path, fetcher_factory=lambda: f)
    assert counts == {"checked": 2, "refreshed": 1, "still_blank": 0, "failed": 0}
    assert f.paths == ["contests/6635843/officials"]
    b = read_bundle(bundle_path(tmp_path, "mbb", "2027", "6635843"))
    assert b["pages"]["officials"] == OFFICIALS
    assert b["captured_at"] == "2026-11-03T08:00:00+00:00"  # the capture time is the original one


def test_refresh_officials_leaves_a_still_blank_crew_and_builds_no_fetcher_when_nothing_qualifies(tmp_path):
    path = _bundle_with_officials(tmp_path, "6635843", OFFICIALS_BLANK)
    f = _TabFetcher({"officials": OFFICIALS_BLANK})
    assert capture.refresh_officials(2027, league="mbb", root=tmp_path, fetcher_factory=lambda: f) == {
        "checked": 1, "refreshed": 0, "still_blank": 1, "failed": 0}  # fmt: skip
    # past the window the bundle is not even opened, and no browser is launched
    old = (datetime.now(timezone.utc) - timedelta(days=30)).timestamp()
    os.utime(path, (old, old))

    def _never():
        raise AssertionError("fetcher built with nothing to refresh")

    assert capture.refresh_officials(2027, league="mbb", root=tmp_path, fetcher_factory=_never) == {
        "checked": 0, "refreshed": 0, "still_blank": 0, "failed": 0}  # fmt: skip


class _PerContestOfficials:
    """Answers each contest's officials tab from *answers* (a str page or an exception to raise)."""

    def __init__(self, answers: Dict[str, object]):
        self.answers = answers
        self.paths: List[str] = []

    def fetch_html(self, path, force=False):
        self.paths.append(path)
        answer = self.answers[path.split("/")[1]]
        if isinstance(answer, BaseException):
            raise answer
        return answer


def test_refresh_officials_skips_one_failing_contest_and_refreshes_the_rest(tmp_path, monkeypatch):
    """Deleted MBB contest 6634732 swept the proxy pool every night (2026-12-02..04) and, sorted first,
    left every contest after it unrefreshed."""
    monkeypatch.setattr(capture.random, "shuffle", lambda paths: None)
    for cid in ("6634732", "6635843", "6635900"):
        _bundle_with_officials(tmp_path, cid, OFFICIALS_BLANK)
    f = _PerContestOfficials({"6634732": AssetFetchError("pool exhausted"), "6635843": OFFICIALS, "6635900": OFFICIALS})
    counts = capture.refresh_officials(2027, league="mbb", root=tmp_path, fetcher_factory=lambda: f)
    assert counts == {"checked": 3, "refreshed": 2, "still_blank": 0, "failed": 1}
    assert f.paths == [f"contests/{c}/officials" for c in ("6634732", "6635843", "6635900")]
    assert read_bundle(bundle_path(tmp_path, "mbb", "2027", "6635900"))["pages"]["officials"] == OFFICIALS


def test_refresh_officials_halts_on_two_failures_in_a_row(tmp_path, monkeypatch):
    """Two in a row is the session, not a page: stop like capture's BAN-SUSPECT instead of sweeping the pool again."""
    monkeypatch.setattr(capture.random, "shuffle", lambda paths: None)
    for cid in ("6634732", "6635843", "6635900"):
        _bundle_with_officials(tmp_path, cid, OFFICIALS_BLANK)
    f = _PerContestOfficials({"6634732": AssetFetchError("a"), "6635843": AssetFetchError("b"), "6635900": OFFICIALS})
    with pytest.raises(AssetFetchError, match="b"):
        capture.refresh_officials(2027, league="mbb", root=tmp_path, fetcher_factory=lambda: f)
    assert f.paths == ["contests/6634732/officials", "contests/6635843/officials"]  # the third is never asked


def test_refresh_officials_answers_between_failures_reset_the_run(tmp_path, monkeypatch):
    """Every answer between two failures resets the run: a page-server error, a NoDataError and a refresh.
    Dropping any one reset makes the second failure halt the pass."""
    monkeypatch.setattr(capture.random, "shuffle", lambda paths: None)
    from sportsdataverse.mbb.mbb_ncaa_fetch import _PageServerError

    answers: Dict[str, object] = {
        "6634700": AssetFetchError("a"),
        "6634710": _PageServerError("HTTP 500 on 3 proxies"),  # the origin's answer: the session is fine
        "6634720": AssetFetchError("b"),
        "6634730": NoDataError("Contest not found"),
        "6634740": AssetFetchError("c"),
        "6634750": OFFICIALS,
        "6634760": AssetFetchError("d"),
        "6634770": OFFICIALS,
    }
    for cid in answers:
        _bundle_with_officials(tmp_path, cid, OFFICIALS_BLANK)
    f = _PerContestOfficials(answers)
    counts = capture.refresh_officials(2027, league="mbb", root=tmp_path, fetcher_factory=lambda: f)
    assert counts == {"checked": 8, "refreshed": 2, "still_blank": 1, "failed": 5}
    assert len(f.paths) == 8  # never halted


def test_team_stats_not_posted_yet_leaves_the_contest_for_the_next_run(tmp_path):
    """A bundled contest is never fetched again, so a team_stats tab not posted yet must not be bundled away."""
    f = _TabFetcher({"team_stats": NotAvailableYetError("Team stats not available"), "officials": OFFICIALS})
    counts = capture.capture_contests(["385627"], 2015, league="wbb", root=tmp_path, fetcher=f)
    assert counts == {"captured": 0, "skipped": 0, "failed": 0, "not_ready": 1}
    assert _written(tmp_path) == []


def test_officials_not_posted_yet_is_bundled_without_them(tmp_path):
    """The crew posts days later and refresh_officials re-asks, so the bundle need not wait for it."""
    f = _TabFetcher({"team_stats": TEAM_STATS, "officials": NotAvailableYetError("Officials not available")})
    counts = capture.capture_contests(["385627"], 2015, league="wbb", root=tmp_path, fetcher=f)
    assert counts["captured"] == 1
    assert "officials" not in read_bundle(bundle_path(tmp_path, "wbb", "2015", "385627"))["pages"]


def test_an_optional_tab_that_is_not_a_contest_page_writes_nothing(tmp_path):
    f = _TabFetcher({"team_stats": "<html><body>Service unavailable</body></html>", "officials": OFFICIALS})
    counts = capture.capture_contests(["385627"], 2015, league="wbb", root=tmp_path, fetcher=f)
    assert counts["failed"] == 1 and counts["captured"] == 0
    assert _written(tmp_path) == []


def test_capture_main_refresh_days_env_falls_back_on_a_bad_value(tmp_path, monkeypatch):
    seen: Dict[str, object] = {}
    monkeypatch.setattr(capture, "_select_pending", lambda master, season: [])
    monkeypatch.setattr(
        capture, "capture_contests", lambda *a, **k: {"captured": 0, "skipped": 0, "failed": 0, "not_ready": 0}
    )

    def _refresh(season, **kwargs):
        seen.update(kwargs)
        return {"checked": 0, "refreshed": 0, "still_blank": 0, "failed": 0}

    monkeypatch.setattr(capture, "refresh_officials", _refresh)
    monkeypatch.setattr(capture, "_vendor_fetcher", lambda vendor, root, **kw: ("vendor", vendor))
    monkeypatch.setenv("NCAA_REFRESH_OFFICIALS_DAYS", "two weeks")
    monkeypatch.setattr(sys, "argv", ["capture", "--season", "2027", "--vendor", "decodo"])
    capture._main("mbb", str(tmp_path))
    assert seen["days"] == 14
    assert seen["fetcher_factory"]() == ("vendor", "decodo")


# --- capture_tabs: the one-tab historical backfill ---------------------------------------------


class _TabFetcherWithCache(_PerContestOfficials):
    """Keeps a cache file per page, as NcaaFetcher.fetch_html does even with force=True."""

    def __init__(self, answers: dict[str, object], cache_dir: Path):
        super().__init__(answers)
        self.config = SimpleNamespace(cache_dir=cache_dir)

    def fetch_html(self, path, force=False):
        html = super().fetch_html(path, force=force)
        cached = cached_path(path, cache_dir=self.config.cache_dir)
        cached.parent.mkdir(parents=True, exist_ok=True)
        cached.write_text(html, encoding="utf-8")
        return html


def _tab_path(root: Path, tab: str, cid: str) -> Path:
    return bundle_path(root, "wbb", "2015", cid, tree=tab_tree(tab))


def test_capture_tabs_stores_the_page_beside_an_untouched_bundle_and_resumes(tmp_path):
    raw = write_bundle(tmp_path, "wbb", "2015", "1", CLEAN, urls={}, captured_at="2026-07-13T00:00:00Z")
    before = raw.read_bytes()
    f = _TabFetcherWithCache({"1": OFFICIALS, "2": OFFICIALS}, tmp_path / "cache")
    kwargs = {"league": "wbb", "root": tmp_path}
    assert capture.capture_tabs(["1", "2"], 2015, "officials", fetcher_factory=lambda: f, **kwargs) == {
        "captured": 2, "skipped": 0, "unavailable": 0, "failed": 0}  # fmt: skip
    assert raw.read_bytes() == before
    stored = read_bundle(_tab_path(tmp_path, "officials", "1"))
    assert stored["pages"] == {"officials": OFFICIALS}
    assert stored["urls"] == {"officials": "https://stats.ncaa.org/contests/1/officials"}
    # no second copy of 250k pages, nor an empty folder for each
    assert [p.name for p in (tmp_path / "cache").rglob("*")] == ["stats.ncaa.org", "contests"]

    def _never():
        raise AssertionError("fetcher built with nothing to fetch")

    again = capture.capture_tabs(["1", "2"], 2015, "officials", fetcher_factory=_never, **kwargs)
    assert again == {"captured": 0, "skipped": 2, "unavailable": 0, "failed": 0}
    # the other tab of the same contest is its own file, so it is still to do
    g = _PerContestOfficials({"1": TEAM_STATS})
    assert capture.capture_tabs(["1"], 2015, "team_stats", fetcher_factory=lambda: g, **kwargs)["captured"] == 1


@pytest.mark.parametrize("answer", [NoDataError("404"), NotAvailableYetError("Officials not available")])
def test_capture_tabs_stores_no_such_page_as_the_answer(tmp_path, answer):
    f = _PerContestOfficials({"1": answer})
    counts = capture.capture_tabs(["1"], 2015, "officials", league="wbb", root=tmp_path, fetcher_factory=lambda: f)
    assert counts["unavailable"] == 1
    assert read_bundle(_tab_path(tmp_path, "officials", "1"))["pages"] == {"officials": ""}


@pytest.mark.parametrize(
    "bad",
    [AssetFetchError("pool exhausted"), DENIED, ValueError("HTTP 422; not retried")],
    ids=["transport", "denied", "http_422"],
)
def test_capture_tabs_skips_one_bad_page_and_halts_on_two_in_a_row(tmp_path, monkeypatch, bad):
    monkeypatch.setattr(capture.random, "shuffle", lambda todo: None)
    f = _PerContestOfficials({"1": bad, "2": OFFICIALS, "3": bad, "4": bad, "5": OFFICIALS})
    with pytest.raises(SystemExit, match="contest_id=4"):
        capture.capture_tabs(
            ["1", "2", "3", "4", "5"], 2015, "officials", league="wbb", root=tmp_path, fetcher_factory=lambda: f
        )
    assert len(f.paths) == 4
    assert _written(tmp_path) == ["2.json.gz"]  # a failed page is left for the next run


def test_capture_tabs_a_server_error_is_never_a_ban_and_is_retried_next_run(tmp_path):
    err = _PageServerError("HTTP 500")
    f = _PerContestOfficials({"1": err, "2": err, "3": err})
    counts = capture.capture_tabs(
        ["1", "2", "3"], 2015, "officials", league="wbb", root=tmp_path, fetcher_factory=lambda: f
    )
    assert counts["failed"] == 3 and _written(tmp_path) == []


def test_capture_tabs_refuses_an_unknown_tab(tmp_path):
    with pytest.raises(ValueError, match="box_score"):
        capture.capture_tabs(["1"], 2015, "box_score", league="wbb", root=tmp_path, fetcher_factory=lambda: None)


def test_capture_main_tab_mode_shards_the_bundled_contests_and_captures_nothing_new(tmp_path, monkeypatch, capsys):
    for cid in ("1", "2", "3"):
        write_bundle(tmp_path, "wbb", "2015", cid, CLEAN, urls={}, captured_at="2026-07-13T00:00:00Z")
    f = _PerContestOfficials({"1": OFFICIALS, "3": OFFICIALS})
    built: list[object] = []
    monkeypatch.setattr(capture, "_vendor_fetcher", lambda vendor, root, **kw: built.append(kw) or f)
    monkeypatch.setattr(capture, "capture_contests", lambda *a, **k: pytest.fail("captured new contests"))
    argv = ["capture", "--season", "2015", "--tab", "officials", "--vendor", "decodo", "--shard", "0/2"]
    monkeypatch.setattr(sys, "argv", argv)
    capture._main("wbb", str(tmp_path))
    assert sorted(f.paths) == ["contests/1/officials", "contests/3/officials"]
    assert built == [{"shard_i": 0, "shard_n": 2}]
    assert "captured=2 skipped=0" in capsys.readouterr().out
    monkeypatch.setattr(sys, "argv", ["capture", "--season", "2014", "--tab", "officials"])
    with pytest.raises(SystemExit, match="no bundles"):
        capture._main("wbb", str(tmp_path))


@pytest.mark.parametrize(
    ("tab", "page"),
    [
        ("officials", OFFICIALS.replace("Official</th>", "</th>")),  # the header's linescore still has rows
        ("officials", OFFICIALS.rstrip()[:-20]),
        ("team_stats", TEAM_STATS.replace("rankings_table", "other")),
        ("team_stats", TEAM_STATS.rstrip()[:-20]),
        ("officials", TEAM_STATS),
        ("officials", CLEAN["box_score"]),
    ],
    ids=["no_table", "cut_off", "ts_no_table", "ts_cut_off", "other_tab", "box_score"],
)
def test_capture_tabs_never_stores_a_page_without_the_tabs_own_table(tmp_path, tab, page):
    f = _PerContestOfficials({"1": page})
    counts = capture.capture_tabs(["1"], 2015, tab, league="wbb", root=tmp_path, fetcher_factory=lambda: f)
    assert counts["failed"] == 1 and not _tab_path(tmp_path, tab, "1").exists()


def test_a_blank_crew_page_is_a_whole_page(tmp_path):
    f = _PerContestOfficials({"1": OFFICIALS_BLANK})
    counts = capture.capture_tabs(["1"], 2015, "officials", league="wbb", root=tmp_path, fetcher_factory=lambda: f)
    assert counts["captured"] == 1


def test_capture_tabs_skips_a_bundle_that_already_has_the_tab_but_not_a_blank_one(tmp_path):
    for cid, page in (("1", OFFICIALS), ("2", OFFICIALS_BLANK)):
        write_bundle(tmp_path, "wbb", "2015", cid, {**CLEAN, "officials": page}, {}, "2026-07-13T00:00:00Z")
    f = _PerContestOfficials({"2": OFFICIALS})
    counts = capture.capture_tabs(["1", "2"], 2015, "officials", league="wbb", root=tmp_path, fetcher_factory=lambda: f)
    assert f.paths == ["contests/2/officials"] and counts["skipped"] == 1


@pytest.mark.parametrize(("current", "stored"), [(2015, False), (2016, True)])
def test_capture_tabs_not_available_is_final_only_once_the_season_is_over(tmp_path, monkeypatch, current, stored):
    monkeypatch.setattr("sportsdataverse.mbb.mbb_schedule.most_recent_mbb_season", lambda: current)
    f = _PerContestOfficials({"1": NotAvailableYetError("Officials not available")})
    counts = capture.capture_tabs(["1"], 2015, "officials", league="wbb", root=tmp_path, fetcher_factory=lambda: f)
    assert counts["unavailable"] == 1 and _tab_path(tmp_path, "officials", "1").exists() is stored


def test_capture_tabs_shuffles_and_stops_at_max_contests(tmp_path, monkeypatch):
    monkeypatch.setattr(capture.random, "shuffle", lambda todo: todo.reverse())
    f = _PerContestOfficials({c: OFFICIALS for c in "123"})
    capture.capture_tabs(
        ["1", "2", "3"], 2015, "officials", league="wbb", root=tmp_path, fetcher_factory=lambda: f, max_contests=2
    )
    assert f.paths == ["contests/3/officials", "contests/2/officials"]


def test_refresh_officials_leaves_a_bundle_whose_crew_was_backfilled(tmp_path):
    write_bundle(tmp_path, "wbb", "2015", "1", CLEAN, {}, "2026-07-13T00:00:00Z")
    write_bundle(
        tmp_path, "wbb", "2015", "1", {"officials": OFFICIALS}, {}, "2026-12-22T00:00:00Z", tree=tab_tree("officials")
    )

    def _never():
        raise AssertionError("re-fetched a backfilled crew")

    assert capture.refresh_officials(2015, league="wbb", root=tmp_path, fetcher_factory=_never)["checked"] == 1


def test_refresh_officials_never_stores_a_cut_off_crew(tmp_path):
    """A page cut after the first official parses to one row, which would have been kept for good."""
    path = _bundle_with_officials(tmp_path, "6635843", OFFICIALS_BLANK)
    before = path.read_bytes()
    f = _PerContestOfficials({"6635843": OFFICIALS.rstrip()[:-20]})
    counts = capture.refresh_officials(2027, league="mbb", root=tmp_path, fetcher_factory=lambda: f)
    assert (counts["failed"], counts["refreshed"]) == (1, 0) and path.read_bytes() == before


@pytest.mark.parametrize(("current", "stored"), [(2015, False), (2016, True)])
def test_capture_tabs_leaves_a_blank_crew_for_later_while_the_season_is_on(tmp_path, monkeypatch, current, stored):
    monkeypatch.setattr("sportsdataverse.mbb.mbb_schedule.most_recent_mbb_season", lambda: current)
    f = _PerContestOfficials({"1": OFFICIALS_BLANK})
    counts = capture.capture_tabs(["1"], 2015, "officials", league="wbb", root=tmp_path, fetcher_factory=lambda: f)
    assert counts["captured"] == int(stored) and counts["unavailable"] == int(not stored)
    assert _tab_path(tmp_path, "officials", "1").exists() is stored


def test_capture_tabs_fetches_past_an_unreadable_bundle(tmp_path):
    write_bundle(tmp_path, "wbb", "2015", "1", CLEAN, {}, "2026-07-13T00:00:00Z").write_bytes(b"")
    f = _PerContestOfficials({"1": OFFICIALS})
    counts = capture.capture_tabs(["1"], 2015, "officials", league="wbb", root=tmp_path, fetcher_factory=lambda: f)
    assert counts["captured"] == 1


def test_capture_tabs_bypasses_the_page_cache_and_closes_its_fetcher(tmp_path):
    seen: list[object] = []

    class _F(_PerContestOfficials):
        def fetch_html(self, path, force=False):
            seen.append(force)
            return super().fetch_html(path, force=force)

        def __exit__(self, *exc):
            seen.append("closed")

    f = _F({"1": OFFICIALS})
    capture.capture_tabs(["1"], 2015, "officials", league="wbb", root=tmp_path, fetcher_factory=lambda: f)
    assert seen == [True, "closed"]


def test_capture_main_tab_mode_honors_max_contests_and_reports_what_is_left(tmp_path, monkeypatch, capsys):
    for cid in ("1", "2", "3"):
        write_bundle(tmp_path, "wbb", "2015", cid, CLEAN, urls={}, captured_at="2026-07-13T00:00:00Z")
    f = _PerContestOfficials({c: OFFICIALS for c in "123"})
    monkeypatch.setattr(capture, "_vendor_fetcher", lambda vendor, root, **kw: f)
    argv = ["capture", "--season", "2015", "--tab", "officials", "--vendor", "v", "--max-contests", "1"]
    monkeypatch.setattr(sys, "argv", argv)
    capture._main("wbb", str(tmp_path))
    assert "captured=1 skipped=0 unavailable=0 failed=0 remaining=2" in capsys.readouterr().out


def test_refresh_officials_asks_in_random_order_and_skips_an_unreadable_bundle(tmp_path, monkeypatch):
    """Two bad pages side by side halted every night's pass at the same place."""
    monkeypatch.setattr(capture.random, "shuffle", lambda paths: paths.reverse())
    for cid in ("6634732", "6635843", "6635900"):
        path = _bundle_with_officials(tmp_path, cid, OFFICIALS_BLANK)
    path.write_bytes(b"")
    f = _PerContestOfficials({"6634732": OFFICIALS, "6635843": OFFICIALS})
    counts = capture.refresh_officials(2027, league="mbb", root=tmp_path, fetcher_factory=lambda: f)
    assert f.paths == ["contests/6635843/officials", "contests/6634732/officials"]
    assert counts == {"checked": 3, "refreshed": 2, "still_blank": 0, "failed": 1}


def test_capture_main_tab_mode_reports_what_is_left_of_its_own_shard(tmp_path, monkeypatch, capsys):
    for cid in ("1", "2", "3", "4"):
        write_bundle(tmp_path, "wbb", "2015", cid, CLEAN, urls={}, captured_at="2026-07-13T00:00:00Z")
    f = _PerContestOfficials({c: OFFICIALS for c in "1234"})
    monkeypatch.setattr(capture, "_vendor_fetcher", lambda vendor, root, **kw: f)
    argv = ["capture", "--season", "2015", "--tab", "officials", "--vendor", "v", "--shard", "0/2"]
    monkeypatch.setattr(sys, "argv", argv)
    capture._main("wbb", str(tmp_path))
    assert "captured=2 skipped=0 unavailable=0 failed=0 remaining=0" in capsys.readouterr().out


def test_a_rejected_page_is_not_left_in_the_page_cache(tmp_path):
    f = _TabFetcherWithCache({"1": OFFICIALS.rstrip()[:-20]}, tmp_path / "cache")
    counts = capture.capture_tabs(["1"], 2015, "officials", league="wbb", root=tmp_path, fetcher_factory=lambda: f)
    assert counts["failed"] == 1
    assert not [p for p in (tmp_path / "cache").rglob("*") if p.is_file()]


def test_an_unreadable_backfilled_page_counts_as_missing(tmp_path):
    """It must be fetched again, and must not hide the bundle beside it from the parser or the officials refresh."""
    path = write_bundle(
        tmp_path, "wbb", "2015", "1", {**CLEAN, "officials": OFFICIALS_BLANK}, {}, "2026-07-13T00:00:00Z"
    )
    sidecar = _tab_path(tmp_path, "officials", "1")
    sidecar.parent.mkdir(parents=True)
    sidecar.write_bytes(b"not gzip")
    assert read_bundle_with_tabs(path, ("officials",))["pages"]["officials"] == OFFICIALS_BLANK
    f = _PerContestOfficials({"1": OFFICIALS})
    kwargs = {"league": "wbb", "root": tmp_path, "fetcher_factory": lambda: f}
    assert capture.capture_tabs(["1"], 2015, "officials", **kwargs)["captured"] == 1
    assert read_bundle_with_tabs(path, ("officials",))["pages"]["officials"] == OFFICIALS
    sidecar.write_bytes(b"not gzip")
    assert capture.refresh_officials(2015, **kwargs)["refreshed"] == 1


def test_discovery_reuses_illinois_schedule_across_duplicates_and_missing_pages(tmp_path):
    import csv

    root = tmp_path / "archive"
    season = FIX / "bigballr"
    html = (season / "html/team_609554.html").read_text(encoding="utf8")
    with (season / "oracle/mbb/team_schedule.csv").open(encoding="utf8") as f:
        expected = sorted({r["Game_ID"] for r in csv.DictReader(f) if r["Game_ID"].isdigit()})
    calls = []

    def fetch(team_id):
        calls.append(team_id)
        if team_id != 609554:
            raise NoDataError("HTTP 404")
        return html

    for _ in range(2):
        result = discover.discover_season(2026, league="mbb", team_ids=[609554, 7, 609554], fetch_fn=fetch, root=root)
        assert result["contest_id"].to_list() == expected
    assert calls == [609554, 7, 7]
    assert (root / "mbb/schedule_master.parquet").is_file()
    assert list(tmp_path.iterdir()) == [root]


def test_discovery_and_capture_use_the_same_contest_ids(tmp_path):
    import csv

    import polars as pl

    season = FIX / "bigballr"
    html = (season / "html/team_609554.html").read_text(encoding="utf-8")
    with (season / "oracle/mbb/team_schedule.csv").open(encoding="utf-8") as f:
        expected = [r["Game_ID"] for r in csv.DictReader(f) if r["Game_ID"].isdigit()]
    assert expected
    for root in (None, tmp_path):
        assert discover._contest_ids_from_html(html, 609554, "mbb", 2026, root) == expected

    master = tmp_path / "mbb/schedule_master.parquet"
    discover.discover_season(2026, league="mbb", fetch_fn=lambda _: html, team_ids=[609554], root=tmp_path)
    assert capture._select_pending(master, 2026) == sorted(set(expected))
    assert capture._select_pending(master, 2025) == []
    # Losing the text type at the parquet boundary must not silently change path keys.
    pl.read_parquet(master).with_columns(pl.col("contest_id").cast(pl.Int64)).write_parquet(master)
    with pytest.raises(ValueError, match="contest id"):
        capture._select_pending(master, 2026)


def test_optional_tab_requires_decoded_html_before_persistence(tmp_path):
    fetcher = _TabFetcher({"team_stats": TEAM_STATS.encode(), "officials": OFFICIALS})
    with pytest.raises(SystemExit, match="expected HTML text"):
        capture.capture_contests(["5722355"], 2025, league="mbb", root=tmp_path, fetcher=fetcher)
    assert not bundle_path(tmp_path, "mbb", "2025", "5722355").exists()


@pytest.mark.parametrize("failure", [NoDataError, AssetFetchError, NotAvailableYetError])
def test_roster_outage_is_retryable_and_cannot_publish_progress(tmp_path, failure):
    from unittest.mock import Mock

    fetch = Mock(side_effect=failure("unavailable"))
    options = dict(league="mbb", root=tmp_path, team_ids=[ILLINOIS], fetch_fn=fetch)
    assert rosters.capture_rosters(2026, **options) == (0, 0, 1)
    assert fetch.call_count == (3 if failure is AssetFetchError else 1)
    assert not list(tmp_path.rglob("*.json"))
    fetch.side_effect = None
    fetch.return_value = ROSTER_JUL
    assert rosters.capture_rosters(2026, **options) == (1, 0, 0)
    assert rosters.capture_rosters(2026, **options) == (0, 1, 0)
    dest = tmp_path / f"mbb/team_rosters/2026/{ILLINOIS}.json"
    complete = json.loads(dest.read_text(encoding="utf-8"))
    assert len(complete["players"]) == 14
    dest.write_text(json.dumps(complete)[:-1], encoding="utf-8")
    fetch.side_effect = AssertionError("should reparse committed HTML")
    assert rosters.capture_rosters(2026, **options) == (1, 0, 0)
    assert json.loads(dest.read_text(encoding="utf-8"))["players"] == complete["players"]


def test_roster_interrupted_before_publish_keeps_last_complete_payload(tmp_path, monkeypatch):
    from sportsdataverse.scrape.ncaa import _storage

    dest = _saved_roster(tmp_path, "2026-07-13T02:24:03")["payload"]
    original = dest.read_bytes()

    def stop(tmp, path):
        assert path == dest
        assert len(json.loads(tmp.read_text(encoding="utf-8"))["players"]) == 14
        raise OSError("interrupted")

    monkeypatch.setattr(_storage, "publish", stop)
    with pytest.raises(OSError, match="interrupted"):
        rosters._write_team_payload(dest, ROSTER_AUG, ILLINOIS, None, season=2026, league="mbb")
    assert dest.read_bytes() == original
    assert list(dest.parent.iterdir()) == [dest]


def test_discovery_rejects_stale_or_malformed_checkpoints_and_reuses_legacy_ids(tmp_path):
    from unittest.mock import Mock

    html = (FIX / "bigballr/html/team_609554.html").read_text(encoding="utf-8")
    ids = discover._contest_ids_from_html(html, ILLINOIS, "mbb", 2026, None)
    assert ids
    fetch = Mock(return_value=html)
    options = dict(league="mbb", team_ids=[ILLINOIS], fetch_fn=fetch)
    clean = discover.discover_season(2026, **options)
    scratch = tmp_path / "mbb/.discover/2026"
    scratch.mkdir(parents=True)
    saved = scratch / f"{ILLINOIS}.json"
    saved.write_text(json.dumps(ids), encoding="utf-8")
    fetch.reset_mock()
    fetch.side_effect = AssertionError("should resume without fetching")
    assert discover.discover_season(2026, root=tmp_path, **options).equals(clean)
    discover._save_contests(scratch, ILLINOIS, ids, "mbb", 2026)
    checkpoint = json.loads(saved.read_text(encoding="utf-8"))
    assert discover.discover_season(2026, root=tmp_path, **options).equals(clean)
    fetch.assert_not_called()
    for invalid in (
        ids[0],
        [int(ids[0])],
        [None],
        [""],
        [ids[0] + ".json"],
        [ids[0], False],
        {**checkpoint, "season": 2026.0},
        {**checkpoint, "team_id": float(ILLINOIS)},
        {**checkpoint, "season": 2025},
        {**checkpoint, "league": "wbb"},
        {**checkpoint, "team_id": 592003},
        {**checkpoint, "contest_ids": [None]},
    ):
        saved.write_text(json.dumps(invalid), encoding="utf-8")
        assert discover._discovery_checkpoints(tmp_path, "mbb", 2026, [ILLINOIS])[1] == {}
    # Shard retry gets a 404. A final unsharded sweep must still retry that team.
    fetch.side_effect = NoDataError("HTTP 404")
    assert discover.discover_season(2026, root=tmp_path, shard=(0, 2), write_master=False, **options).is_empty()
    fetch.side_effect = None
    assert discover.discover_season(2026, root=tmp_path, **options).equals(clean)
    assert fetch.call_count == 2
    assert json.loads(saved.read_text(encoding="utf-8")) == checkpoint


def test_saved_roster_rejects_conflicting_identity_and_accepts_legacy_payload(tmp_path):
    dest = _saved_roster(tmp_path, "2026-07-13T02:24:03")["payload"]
    data = json.loads(dest.read_text(encoding="utf-8"))
    for field, wrong in (("league", "wbb"), ("team_id", 592003), ("season", 2025), ("season", 2026.0)):
        dest.write_text(json.dumps({**data, field: wrong}), encoding="utf-8")
        assert rosters._saved_roster(dest, None, "mbb", 2026, ILLINOIS) == ({}, False)
    legacy = {"players": data["players"], "team_id": str(ILLINOIS)}
    dest.write_text(json.dumps(legacy), encoding="utf-8")
    assert rosters._saved_roster(dest, None, "mbb", 2026, ILLINOIS) == (legacy, True)


def test_canary_requires_both_captured_game_pages():
    from sportsdataverse.scrape.ncaa import canary

    vendor = {"name": "replay", "type": "offline"}
    rows = [
        {"cid": "385627", "page": page, "cat": canary.classify(CLEAN[page]), "bytes": len(CLEAN[page]), "game_idx": 1}
        for page in canary.PAGES
    ]
    assert "**PASS**" in canary.scorecard(vendor, rows, 1)
    assert "**FAIL**" in canary.scorecard(vendor, [], 0)
    assert "**FAIL**" in canary.scorecard(vendor, rows[:1], 1)
    assert "**FAIL**" in canary.scorecard(vendor, rows[:1] * 2, 1)
    assert canary.classify("") != canary.CLEAN
    rows[1].update(cat=canary.classify(""), bytes=0)
    assert "**FAIL**" in canary.scorecard(vendor, rows, 1)


def test_discovery_does_not_checkpoint_a_blank_team_page(tmp_path, caplog):
    from unittest.mock import Mock

    html = (FIX / "bigballr/html/team_609554.html").read_text(encoding="utf-8")
    fetch = Mock(return_value="")
    options = dict(league="mbb", team_ids=[ILLINOIS], fetch_fn=fetch, root=tmp_path)
    assert discover.discover_season(2026, **options).is_empty()
    assert "1/1 teams skipped" in caplog.text
    assert fetch.call_count == 3
    fetch.return_value = html
    expected = discover._contest_ids_from_html(html, ILLINOIS, "mbb", 2026, None)
    assert discover.discover_season(2026, **options)["contest_id"].to_list() == sorted(set(expected))
    assert fetch.call_count == 4


def test_roster_keeps_zero_when_a_neighboring_jersey_is_blank(tmp_path):
    from unittest.mock import Mock

    # Remove only Boswell's number from the July Illinois capture.
    marker = '<td>4</td>\n        <td data-order="Boswell Kylan">'
    assert ROSTER_JUL.count(marker) == 1
    page = ROSTER_JUL.replace(marker, marker.replace(">4<", "><"))
    fetch = Mock(side_effect=["", page])
    assert rosters.capture_rosters(2026, league="mbb", root=tmp_path, team_ids=[ILLINOIS], fetch_fn=fetch) == (1, 0, 0)
    assert fetch.call_count == 2
    payload = json.loads((tmp_path / f"mbb/team_rosters/2026/{ILLINOIS}.json").read_text(encoding="utf-8"))
    numbers = {row["clean_name"]: row["jersey"] for row in payload["players"]}
    assert len(numbers) == 14
    assert numbers["Kylan Boswell"] == ""
    assert numbers["David Mirkovic"] == "0"
