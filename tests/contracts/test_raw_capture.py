"""Scraping-domain checks (``tools/validation/checks/raw_capture.py``) on real captures.

The fixture repo is built per test from real nfl-raw captures and the real
nfl-raw ESPN crosswalk rows (provenance: ``fixtures/raw_captures/README.md``),
committed into a throwaway git repo because the checks list captures with
``git ls-tree``. Negative cases mutate those real files the way the defect they
model would (a dropped key, a truncated file, a renamed capture).
"""

from __future__ import annotations

import datetime as dt
import gzip
import json
import os
import shutil
import subprocess
from pathlib import Path

import polars as pl
import pytest

from tools.validation import cli
from tools.validation.checks import raw_capture as rc
from tools.validation.raw_repo import EMPTY_BLOB, RawRepo, load_schedule

FIX = Path(__file__).parent / "fixtures" / "raw_captures"
ESPN = "nfl/espn/raw/2026"
AS_OF = dt.date(2026, 12, 16)  # the day after the newest completed fixture game (2026-12-15)
COMPLETED = ["401873119", "401873120", "401873121", "401873122", "401873123"]

pytestmark = pytest.mark.skipif(shutil.which("git") is None, reason="the raw checks list captures with git")


#: Fixture repos are throwaway: keep the developer's global git config (hooks, signing) out of them.
_HERMETIC = {"GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"}


def _git(repo: Path, *args: str) -> None:
    subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, env={**os.environ, **_HERMETIC})


def _commit(repo: Path) -> None:
    _git(repo, "add", "-A")
    _git(repo, "-c", "user.name=fixture", "-c", "user.email=fixture@example.com", "commit", "-q", "-m", "test: fixture")


def _rewrite(path: Path, fn) -> None:
    data = json.loads(gzip.decompress(path.read_bytes()))
    path.write_bytes(gzip.compress(json.dumps(fn(data)).encode()))


@pytest.fixture
def root(tmp_path: Path) -> Path:
    """A checkouts root holding one committed copy of the fixture nfl-raw tree."""
    repo = tmp_path / "checkouts" / "nfl-raw"
    shutil.copytree(FIX / "nfl", repo / "nfl")
    _git(repo, "init", "-q")
    _commit(repo)
    return tmp_path / "checkouts"


def _config(tmp_path: Path, families: dict | None = None, **source) -> Path:
    """The production nfl_raw entry, pointed at the fixture checkout."""
    real = rc.load_config()
    entry = {**real["sources"]["nfl_raw"], "checkout": "nfl-raw", **source}
    entry["families"] = families or {"espn": real["sources"]["nfl_raw"]["families"]["espn"]}
    path = tmp_path / "raw_sources.json"
    path.write_text(json.dumps({"defaults": real["defaults"], "sources": {"nfl_fx": entry}}), encoding="utf-8")
    return path


def _run(root: Path, config: Path, baselines: Path, as_of: dt.date = AS_OF) -> list:
    return rc.run_source("nfl_fx", root=root, as_of=as_of, config=config, baseline_dir=baselines)


def _refresh(root: Path, config: Path, baselines: Path, **kw) -> int:
    return rc.refresh("nfl_fx", root=root, config=config, baseline_dir=baselines, as_of=AS_OF, **kw)


def _by(findings, check: str, severity: str | None = None) -> list:
    return [f for f in findings if f.check == check and (severity is None or f.severity.value == severity)]


def _errors(findings) -> list:
    return [f for f in findings if f.severity.value == "error"]


@pytest.fixture
def setup(root: Path, tmp_path: Path) -> tuple[Path, Path, Path]:
    config = _config(tmp_path)
    baselines = tmp_path / "baselines"
    assert _refresh(root, config, baselines) == 0
    return root, config, baselines


def test_clean_real_captures_have_no_error(setup):
    root, config, baselines = setup
    findings = _run(root, config, baselines)
    assert _errors(findings) == []
    (fresh,) = _by(findings, "raw_freshness")
    assert fresh.severity.value == "info" and fresh.metric == 0.0
    (cov,) = _by(findings, "raw_coverage")
    assert cov.locator["seasons"] == [2026]
    assert cov.locator["families"]["espn"] == {"listed": 7, "sampled": 7, "parsed": 7}


def test_missing_capture_of_a_completed_game_is_an_error(setup):
    root, config, baselines = setup
    (root / "nfl-raw" / ESPN / "401873121.json.gz").unlink()
    _commit(root / "nfl-raw")
    (f,) = _by(_run(root, config, baselines), "raw_completeness", "error")
    assert f.metric == 1.0 and f.expected == 5 and f.sample[0]["id"] == "401873121"


def test_uncaptured_pregame_game_is_not_missing(setup):
    # 401873126 is scheduled (not completed) and has no capture: not a gap.
    root, config, baselines = setup
    assert not _by(_run(root, config, baselines), "raw_completeness")


def test_zero_byte_capture_is_caught_from_the_listing(setup):
    root, config, baselines = setup
    (root / "nfl-raw" / ESPN / "401873122.json.gz").write_bytes(b"")
    _commit(root / "nfl-raw")
    entries = {e.name: e for e in RawRepo(root / "nfl-raw").list_dir(ESPN)}
    assert entries["401873122.json.gz"].oid == EMPTY_BLOB
    errs = _by(_run(root, config, baselines), "raw_integrity", "error")
    assert [f.message for f in errs] == ["espn: 1 zero-byte capture(s)"]


def test_truncated_capture_does_not_parse(setup):
    root, config, baselines = setup
    p = root / "nfl-raw" / ESPN / "401873120.json.gz"
    p.write_bytes(p.read_bytes()[:200])
    _commit(root / "nfl-raw")
    (f,) = _by(_run(root, config, baselines), "raw_integrity", "error")
    assert f.locator["kind"] == "unparseable" and f.sample[0]["id"] == "401873120"


def test_capture_under_the_wrong_game_id_is_an_error(setup):
    root, config, baselines = setup
    d = root / "nfl-raw" / ESPN
    shutil.copyfile(d / "401873119.json.gz", d / "401873120.json.gz")
    _commit(root / "nfl-raw")
    (f,) = _by(_run(root, config, baselines), "raw_integrity", "error")
    assert f.sample == [{"id": "401873120", "expected": "401873120", "inside": "401873119"}]


def test_orphans_warn_and_captures_past_the_schedule_error(setup):
    root, config, baselines = setup
    d = root / "nfl-raw" / ESPN
    shutil.copyfile(d / "401873119.json.gz", d / "401873999.json.gz")  # past every scheduled id
    shutil.copyfile(d / "401873119.json.gz", d / "300000001.json.gz")  # unknown, older id range
    _commit(root / "nfl-raw")
    found = _by(_run(root, config, baselines), "raw_completeness")
    kinds = {f.locator["kind"]: f for f in found}
    assert kinds["schedule_behind"].severity.value == "error"
    assert kinds["schedule_behind"].sample == [{"id": "401873999"}]
    assert kinds["orphan"].severity.value == "warn" and kinds["orphan"].needs_judgment


def test_capture_lag_beyond_the_limit_is_an_error(root, tmp_path):
    config = _config(tmp_path, freshness_days=1)
    baselines = tmp_path / "baselines"
    assert _refresh(root, config, baselines) == 0
    for gid in ("401873122", "401873123"):  # the 2026-12-14 and 2026-12-15 games
        (root / "nfl-raw" / ESPN / f"{gid}.json.gz").unlink()
    _commit(root / "nfl-raw")
    (f,) = _by(_run(root, config, baselines), "raw_freshness")
    assert f.severity.value == "error" and f.metric == 2.0  # newest capture is 2026-12-13


def test_off_season_never_alarms(setup):
    root, config, baselines = setup
    (root / "nfl-raw" / ESPN / "401873123.json.gz").unlink()
    _commit(root / "nfl-raw")
    (f,) = _by(_run(root, config, baselines, as_of=dt.date(2027, 3, 1)), "raw_freshness")
    assert f.severity.value == "info" and f.message.startswith("off-season")


def test_schedule_that_stopped_updating_is_an_error(setup):
    root, config, baselines = setup
    games = root / "nfl-raw" / "nfl/espn/crosswalk/games.json"
    rows = json.loads(games.read_text(encoding="utf-8"))
    for r in rows:
        if r["kickoff_utc"] >= "2026-12-13":
            r["status"] = "STATUS_SCHEDULED"
    games.write_text(json.dumps(rows), encoding="utf-8")
    _commit(root / "nfl-raw")
    (f,) = _by(_run(root, config, baselines), "raw_freshness")
    assert f.severity.value == "error" and f.message.startswith("schedule stale")


def test_persistent_drift_errors_and_new_keys_warn(setup, monkeypatch):
    root, config, baselines = setup
    monkeypatch.setattr(rc, "MIN_REQUIRED_FILES", 1)  # the fixture baseline has 7 files

    def drift(d: dict) -> dict:
        d.pop("standings")  # a section every fixture capture carries
        d["boxscore"] = "n/a"  # object -> string
        d["newSection"] = {"x": 1}
        return d

    for p in (root / "nfl-raw" / ESPN).glob("*.json.gz"):
        _rewrite(p, drift)
    _commit(root / "nfl-raw")
    drift_f = {(f.locator["kind"], f.severity.value): f for f in _by(_run(root, config, baselines), "raw_schema_drift")}
    assert drift_f[("missing key", "error")].sample[0]["key"] == "standings"
    assert drift_f[("type change", "error")].sample[0] | {"ids": None} == {
        "key": "boxscore",
        "type": "string",
        "baseline_types": "object",
        "files": 7,
        "newest_files": 7,
        "ids": None,
    }
    assert drift_f[("new key", "warn")].sample[0]["key"] == "newSection"


def test_scattered_missing_key_is_variance_not_a_gate(setup, monkeypatch):
    root, config, baselines = setup
    monkeypatch.setattr(rc, "MIN_REQUIRED_FILES", 1)
    _rewrite(root / "nfl-raw" / ESPN / "401873120.json.gz", lambda d: {k: v for k, v in d.items() if k != "standings"})
    _commit(root / "nfl-raw")
    (f,) = _by(_run(root, config, baselines), "raw_schema_drift")
    assert f.severity.value == "warn" and f.locator["kind"] == "missing key" and f.needs_judgment


def test_refresh_refuses_to_drop_a_key_until_accepted(setup):
    root, config, baselines = setup
    path = rc.baseline_path("nfl_fx", baselines)
    before = path.read_text(encoding="utf-8")
    for p in (root / "nfl-raw" / ESPN).glob("*.json.gz"):
        _rewrite(p, lambda d: {k: v for k, v in d.items() if k != "standings"})
    _commit(root / "nfl-raw")
    assert _refresh(root, config, baselines) == 3
    assert path.read_text(encoding="utf-8") == before
    assert (
        _refresh(
            root, config, baselines, accept_worse=("families/espn/top/standings", "families/espn/second/standings")
        )
        == 0
    )
    assert "standings" not in json.loads(path.read_text(encoding="utf-8"))["families"]["espn"]["top"]


def test_inner_id_column_matches_through_the_schedule(root, tmp_path):
    real = rc.load_config()["sources"]["nfl_raw"]["families"]
    config = _config(tmp_path, families={"shield": real["shield"]})
    baselines = tmp_path / "baselines"
    assert _refresh(root, config, baselines) == 0
    assert _by(_run(root, config, baselines), "raw_integrity") == []
    games = root / "nfl-raw" / "nfl/espn/crosswalk/games.json"
    rows = json.loads(games.read_text(encoding="utf-8"))
    for r in rows:
        if r["game_id"] == "2026_15_SF_LAC":
            r["shield_game_id"] = "00000000-0000-0000-0000-000000000000"
    games.write_text(json.dumps(rows), encoding="utf-8")
    _commit(root / "nfl-raw")
    (f,) = _by(_run(root, config, baselines), "raw_integrity", "error")
    assert f.sample[0]["id"] == "2026_15_SF_LAC" and f.locator["kind"] == "game id mismatch"


def test_r_written_schedule_with_non_utf8_metadata_loads(tmp_path):
    src = FIX / "nhl_schedule_master_tail.parquet"
    with pytest.raises(pl.exceptions.ComputeError):
        pl.read_parquet(src)  # the real file's R attributes blob is not UTF-8
    repo = tmp_path / "nhl"
    (repo / "nhl").mkdir(parents=True)
    shutil.copyfile(src, repo / "nhl" / "nhl_schedule_master.parquet")
    spec = rc.load_config()["sources"]["nhl_raw"]["schedule"]
    sched = load_schedule(RawRepo(repo), spec)
    assert sched.schema["id"] == pl.String and sched.height == 6
    assert sched.get_column("completed").all()
    assert sched.get_column("id").str.contains(r"^\d{10}$").all()


def test_signature_collapses_id_keys_and_tracks_always_present():
    sig = rc.signature({"timeouts": {"12": {"a": 1}, "34": {"a": 2}}, "plays": [{"id": "1", "x": None}, {"id": "2"}]})
    assert sig["second"]["timeouts"]["types"] == {rc.ID_KEY: {"object"}}
    assert sig["second"]["plays[]"]["always"] == {"id"}
    assert sig["second"]["plays[]"]["types"] == {"id": {"string"}, "x": {"null"}}


def test_committed_baselines_cover_every_configured_source():
    cfg = rc.load_config()
    for name, src in cfg["sources"].items():
        base = rc.load_baseline(name)
        assert base is not None, f"no committed baseline for {name}"
        assert base["repo"] == src["repo"]
        assert set(base["families"]) == set(src["families"])
        for fam in base["families"].values():
            assert fam["n_files"] >= rc.MIN_REQUIRED_FILES


def test_cli_raw_subcommand_emits_json(root, tmp_path, capsys):
    dest = tmp_path / "cli" / "nflverse-dev" / "nfl-raw"
    shutil.copytree(root / "nfl-raw", dest)
    rc_code = cli.main(
        ["raw", "--source", "nfl_raw", "--root", str(tmp_path / "cli"), "--as-of", "2026-12-16", "--json"]
    )
    out = json.loads(capsys.readouterr().out)
    assert {f["dataset"] for f in out} == {"nfl_raw"}
    assert any(f["check"] == "raw_coverage" for f in out)
    # the fixture holds pregame shield shells only, so the completed games' shield captures are missing
    assert rc_code == 1 and any(f["check"] == "raw_completeness" and f["severity"] == "error" for f in out)
