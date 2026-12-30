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
import zlib
from pathlib import Path

import polars as pl
import pytest

from tools.validation import cli
from tools.validation.checks import raw_capture as rc
from tools.validation.raw_repo import EMPTY_BLOB, Entry, RawRepo, load_schedule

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
    # the two pregame captures (401873124/5) are listed but never sampled
    assert cov.locator["families"]["espn"] == {"listed": 7, "sampled": 5, "parsed": 5}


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


def test_one_corrupt_capture_does_not_lose_the_other_findings(setup):
    # Damaged deflate bytes raise zlib.error, which is neither an OSError nor a ValueError.
    root, config, baselines = setup
    p = root / "nfl-raw" / ESPN / "401873120.json.gz"
    raw = p.read_bytes()
    raw = raw[:3] + b"\x00" + raw[4:10] + b"\x07" + raw[11:]  # a block type deflate doesn't have
    with pytest.raises(zlib.error):
        gzip.decompress(raw)
    p.write_bytes(raw)
    _commit(root / "nfl-raw")
    found = _run(root, config, baselines)
    (f,) = _by(found, "raw_integrity", "error")
    assert f.locator["kind"] == "unparseable" and [r["id"] for r in f.sample] == ["401873120"]
    assert _by(found, "raw_coverage")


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
    assert kinds["orphan"].locator["id_ranges"] == {"below": 1, "within": 0, "above": 0, "unknown": 0}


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
    assert f.severity.value == "info" and "off-season" in f.message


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
    assert f.severity.value == "error" and "schedule stale" in f.message


def test_persistent_drift_errors_and_new_keys_warn(setup, monkeypatch):
    root, config, baselines = setup
    monkeypatch.setattr(rc, "MIN_REQUIRED_FILES", 1)  # the fixture baseline has 5 files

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
        "files": 5,
        "newest_files": 5,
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


def _set_rows(root: Path, match, **values) -> None:
    games = root / "nfl-raw" / "nfl/espn/crosswalk/games.json"
    rows = json.loads(games.read_text(encoding="utf-8"))
    for r in rows:
        if match(r):
            r.update(values)
    games.write_text(json.dumps(rows), encoding="utf-8")
    _commit(root / "nfl-raw")


def test_inner_id_column_matches_through_the_schedule(root, tmp_path):
    # The Shield fixtures are week-15 shells; only completed games are sampled, so mark them final.
    _set_rows(root, lambda r: r["week"] == 15, status="STATUS_FINAL")
    real = rc.load_config()["sources"]["nfl_raw"]["families"]
    config = _config(tmp_path, families={"shield": real["shield"]})
    baselines = tmp_path / "baselines"
    later = dt.date(2026, 12, 22)
    assert rc.refresh("nfl_fx", root=root, config=config, baseline_dir=baselines, as_of=later) == 0
    assert _by(_run(root, config, baselines, as_of=later), "raw_integrity") == []
    _set_rows(root, lambda r: r["game_id"] == "2026_15_SF_LAC", shield_game_id="00000000-0000-0000-0000-000000000000")
    (f,) = _by(_run(root, config, baselines, as_of=later), "raw_integrity", "error")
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


def test_refresh_refuses_a_required_share_dropping_below_one(setup):
    # One capture losing `standings` lowers its share from 1.0 to 0.8: it would stop being required.
    root, config, baselines = setup
    _rewrite(root / "nfl-raw" / ESPN / "401873120.json.gz", lambda d: {k: v for k, v in d.items() if k != "standings"})
    _commit(root / "nfl-raw")
    assert _refresh(root, config, baselines) == 3
    assert rc.load_baseline("nfl_fx", baselines)["families"]["espn"]["top"]["standings"]["present"] == 1.0
    assert _refresh(root, config, baselines, accept_worse=("families/espn/top/standings",)) == 0
    assert rc.load_baseline("nfl_fx", baselines)["families"]["espn"]["top"]["standings"]["present"] == 0.8


def test_baseline_worse_guards_only_gated_shares():
    assert rc.baseline_worse(("families", "f", "top", "k", "present"), 1.0, 0.9)
    assert rc.baseline_worse(("families", "f", "second", "p", "keys", "c", "always"), 1.0, 0.5)
    assert rc.baseline_worse(("families", "f", "top", "k", "types", "object"), 1.0, 0.9)
    assert not rc.baseline_worse(("families", "f", "top", "k", "types", "empty"), 1.0, 0.9)
    assert not rc.baseline_worse(("families", "f", "top", "k", "present"), 0.8, 0.6)  # never gated
    assert not rc.baseline_worse(("families", "f", "n_files"), 150, 140)
    assert rc.baseline_worse(("families", "f", "n_files"), 150, 19)  # its required keys would stop being checked


def test_pregame_captures_are_never_sampled(setup, monkeypatch):
    # 401873124/5 are the newest captures by date, but previews: no drives, no box score.
    root, config, baselines = setup
    monkeypatch.setattr(rc, "MIN_REQUIRED_FILES", 1)
    cfg, repo, sched, seasons = rc._prepare("nfl_fx", root, AS_OF, config)
    fam = cfg["families"]["espn"]
    captured, _ = rc.list_family(repo, fam, seasons)
    assert {"401873124", "401873125"} <= set(captured)
    sample = rc._sample_for(cfg, fam, sched, captured, seasons, AS_OF, 20, "seed")
    assert sample[:2] == ["401873123", "401873122"] and set(sample) == set(COMPLETED)
    assert not _by(_run(root, config, baselines), "raw_schema_drift")


def test_section_that_empties_out_is_drift(setup, monkeypatch):
    root, config, baselines = setup
    monkeypatch.setattr(rc, "MIN_REQUIRED_FILES", 1)
    for gid in COMPLETED:
        _rewrite(root / "nfl-raw" / ESPN / f"{gid}.json.gz", lambda d: {**d, "standings": {}})
    _commit(root / "nfl-raw")
    (f,) = _by(_run(root, config, baselines), "raw_schema_drift", "error")
    assert f.locator["kind"] == "emptied" and f.sample[0]["key"] == "standings"
    assert f.sample[0]["newest_files"] == 5
    assert f.locator["affected_files"] == len(COMPLETED)


def test_newer_season_directory_means_a_stale_schedule_not_the_off_season(setup):
    root, config, baselines = setup
    newer = root / "nfl-raw" / "nfl/espn/raw/2027"
    newer.mkdir()
    shutil.copyfile(root / "nfl-raw" / ESPN / "401873119.json.gz", newer / "401999999.json.gz")
    _commit(root / "nfl-raw")
    findings = _run(root, config, baselines, as_of=dt.date(2027, 3, 1))
    # One cause, one ERROR: completeness reports it; freshness points at it instead of "off-season".
    (fresh,) = _by(findings, "raw_freshness")
    assert fresh.severity.value == "info" and fresh.locator["kind"] == "schedule_behind"
    assert "off-season" not in fresh.message.split(":")[1]
    (behind,) = [f for f in _by(findings, "raw_completeness") if f.locator.get("kind") == "schedule_behind"]
    assert behind.severity.value == "error" and behind.sample == [{"id": "401999999"}]
    assert _errors(findings) == [behind]


#: One real capture per id-path shape, gzipped copies (provenance: fixtures README).
SINGLES = [
    ("nba_raw", "raw", "nba_raw_401910031.json.gz", "401910031"),
    ("cfb_raw", "final", "cfb_final_401858286.json.gz", "401858286"),
    ("nhl_raw", "final", "nhl_final_2025021177.json.gz", "2025021177"),
    ("nhl_raw", "raw", "nhl_raw_2026020532.json.gz", "2026020532"),
    ("pwhl_raw", "final", "pwhl_final_18.json.gz", "18"),
    ("pwhl_raw", "raw", "pwhl_raw_142.json.gz", "142"),
    ("mlb_raw", "statsapi", "mlb_statsapi_824445.json.gz", "824445"),
    ("nba_stats_raw", "playbyplayv3", "nba_stats_playbyplayv3_0022600433.json.gz", "0022600433"),
    (
        "nba_stats_raw",
        "boxscoretraditionalv3_period",
        "nba_stats_boxscoretraditionalv3_period_0022600437.json.gz",
        "0022600437",
    ),
    ("nba_stats_raw", "hustlestatsboxscore", "nba_stats_hustlestatsboxscore_0022600397.json.gz", "0022600397"),
    (
        "wnba_stats_raw",
        "boxscoretraditionalv3",
        "wnba_stats_boxscoretraditionalv3_1022600239.json.gz",
        "1022600239",
    ),
    ("wnba_stats_raw", "boxscoresummaryv2", "wnba_stats_boxscoresummaryv2_1022600050.json.gz", "1022600050"),
    ("ncaa_mbb_raw", "raw", "ncaa_mbb_raw_6634733.json.gz", "6634733"),
    ("ncaa_mbb_raw", "json", "ncaa_mbb_json_6645197.json.gz", "6645197"),
    ("ncaa_wbb_raw", "raw", "ncaa_wbb_raw_6642207.json.gz", "6642207"),
    ("ncaa_wbb_raw", "json", "ncaa_wbb_json_6639716.json.gz", "6639716"),
    ("ncaa_mfb_raw", "raw", "ncaa_mfb_raw_6599413.json.gz", "6599413"),
    ("ncaa_mfb_raw", "json", "ncaa_mfb_json_6620497.json.gz", "6620497"),
]


@pytest.mark.parametrize(("source", "family", "fname", "gid"), SINGLES)
def test_real_capture_matches_production_config_and_baseline(source, family, fname, gid):
    # Production id paths, production baseline, production MIN_REQUIRED_FILES (not patched).
    payload = json.loads(gzip.decompress((FIX / "single" / fname).read_bytes()))
    cfg = rc.source_config(source)
    assert rc.inner_id(payload, cfg["families"][family]["id_paths"]) == gid
    assert rc.unfinished(payload, cfg["families"][family].get("final")) is None
    baseline = rc.load_baseline(source)
    assert baseline["families"][family]["n_files"] >= rc.MIN_REQUIRED_FILES
    found = rc.check_schema_drift(cfg, family, [(gid, rc.signature(payload))], baseline)
    assert [f for f in found if f.severity.value == "error"] == []


def test_a_key_only_some_list_elements_carry_is_still_required_of_the_list():
    # 2026-27 plays carry `details` except on period markers, so its baseline "always" share is below 1.0.
    payload = json.loads(gzip.decompress((FIX / "single" / "nhl_raw_2026020532.json.gz").read_bytes()))
    cfg, baseline = rc.source_config("nhl_raw"), rc.load_baseline("nhl_raw")
    details = baseline["families"]["raw"]["second"]["all_plays[]"]["keys"]["details"]
    assert details["always"] < 1.0 and details["present"] == 1.0
    for play in payload["all_plays"]:
        play.pop("details", None)
    found = rc.check_schema_drift(cfg, "raw", [("2026020532", rc.signature(payload))], baseline)
    (missing,) = [f for f in found if f.locator["kind"] == "missing key"]
    assert missing.severity.value == "error"
    assert [r["key"] for r in missing.sample] == ["all_plays[].details"]


def test_materialize_fetches_into_a_sparse_partial_clone(tmp_path):
    src = tmp_path / "src"
    (src / "d").mkdir(parents=True)
    (src / "README.md").write_text("x\n", encoding="utf-8")
    (src / "d" / "a.json").write_text('{"id": 1}\n', encoding="utf-8")
    (src / "d" / "b.json").write_text('{"id": 2}\n', encoding="utf-8")
    _git(src, "init", "-q")
    _commit(src)
    _git(src, "config", "uploadpack.allowFilter", "true")
    clone = tmp_path / "clone"
    subprocess.run(
        ["git", "clone", "-q", "--depth", "1", "--filter=blob:none", "--sparse", src.as_uri(), str(clone)],
        check=True,
        capture_output=True,
        env={**os.environ, **_HERMETIC},
    )
    _git(clone, "sparse-checkout", "set", "--no-cone", "/README.md")
    repo = RawRepo(clone)
    assert [e.name for e in repo.list_dir("d")] == ["a.json", "b.json"]
    assert not (clone / "d" / "a.json").exists()
    repo.materialize(["d/a.json"])
    assert repo.read_json("d/a.json") == {"id": 1}
    assert not (clone / "d" / "b.json").exists()


def test_off_season_longer_than_the_league_allows_is_a_stall(setup):
    # nfl_raw allows 240 quiet days; the fixture's last completed game is 2026-12-15.
    root, config, baselines = setup
    (ok,) = _by(_run(root, config, baselines, as_of=dt.date(2027, 8, 1)), "raw_freshness")  # 229 days
    assert ok.severity.value == "info" and "off-season" in ok.message
    (f,) = _by(_run(root, config, baselines, as_of=dt.date(2027, 9, 15)), "raw_freshness")  # 274 days
    assert f.severity.value == "error" and f.locator["kind"] == "stalled" and f.actual == 274


def test_every_configured_source_sets_its_off_season_length():
    for name, src in rc.load_config()["sources"].items():
        assert 100 <= src["max_offseason_days"] <= 300, name


def test_refresh_refuses_a_key_gaining_empty(setup, capsys):
    root, config, baselines = setup
    _rewrite(root / "nfl-raw" / ESPN / "401873121.json.gz", lambda d: {**d, "standings": {}})
    _commit(root / "nfl-raw")
    capsys.readouterr()
    assert _refresh(root, config, baselines) == 3
    out = capsys.readouterr().out
    assert "REFUSED: families/espn/top/standings/types/empty: added" in out
    assert "empty" not in rc.load_baseline("nfl_fx", baselines)["families"]["espn"]["top"]["standings"]["types"]
    assert _refresh(root, config, baselines, accept_worse=("families/espn/top/standings",)) == 0


def test_refresh_refuses_a_key_gaining_a_concrete_type(setup, capsys):
    # header.id is a string in every capture; one capture turning it into a number adds a type.
    root, config, baselines = setup
    _rewrite(
        root / "nfl-raw" / ESPN / "401873121.json.gz",
        lambda d: {**d, "header": {**d["header"], "id": int(d["header"]["id"])}},
    )
    _commit(root / "nfl-raw")
    capsys.readouterr()
    assert _refresh(root, config, baselines) == 3
    assert "REFUSED: families/espn/second/header/keys/id/types/number: added" in capsys.readouterr().out


def test_added_types_ignores_new_keys():
    old = {"families": {"f": {"top": {"a": {"types": {"string": 1.0}}}, "second": {}}}}
    new = {"families": {"f": {"top": {"a": {"types": {"string": 1.0}}, "b": {"types": {"array": 1.0}}}, "second": {}}}}
    assert rc.added_types(old, new) == []
    new["families"]["f"]["top"]["a"]["types"]["null"] = 0.1
    assert rc.added_types(old, new) == ["families/f/top/a/types/null"]


def test_freshness_runs_for_every_family(root, tmp_path):
    real = rc.load_config()["sources"]["nfl_raw"]["families"]
    config = _config(tmp_path, families={"espn": real["espn"], "shield": real["shield"]})
    baselines = tmp_path / "baselines"
    # The only captured Shield games are pregame shells. Refuse the
    # entire baseline but still measure freshness for both families.
    assert _refresh(root, config, baselines) == 3
    assert not rc.baseline_path("nfl_fx", baselines).exists()
    fresh = _by(_run(root, config, baselines), "raw_freshness")
    assert sorted(f.locator["family"] for f in fresh) == ["espn", "shield"]


def test_pairing_skips_pending_games_by_the_familys_own_schedule_id(root, tmp_path):
    # Two Shield-keyed families; the second lacks two pregame shells. Pending games keyed by
    # game_id must be skipped; keyed by the ESPN id they would read as unpaired.
    repo = root / "nfl-raw"
    (repo / "nfl/raw2/2026").mkdir(parents=True)
    shutil.copyfile(repo / "nfl/raw/2026/2026_15_SF_LAC.json", repo / "nfl/raw2/2026/2026_15_SF_LAC.json")
    _commit(repo)
    shield = rc.load_config()["sources"]["nfl_raw"]["families"]["shield"]
    config = _config(tmp_path, families={"shield": shield, "shield2": {**shield, "dir": "nfl/raw2/{season}"}})
    findings = _run(root, config, tmp_path / "none")
    assert not [f for f in _by(findings, "raw_completeness") if f.locator.get("kind") == "unpaired"]


def test_schedule_behind_is_one_error_across_families(setup, tmp_path):
    root, _, baselines = setup
    espn = rc.load_config()["sources"]["nfl_raw"]["families"]["espn"]
    config = _config(tmp_path, families={"espn": espn, "espn_copy": espn})
    d = root / "nfl-raw" / ESPN
    shutil.copyfile(d / "401873119.json.gz", d / "401873999.json.gz")
    _commit(root / "nfl-raw")
    behind = [
        f for f in _by(_run(root, config, baselines), "raw_completeness") if f.locator.get("kind") == "schedule_behind"
    ]
    assert len(behind) == 1 and behind[0].locator["families"] == ["espn", "espn_copy"]


def _schedule_repo(tmp_path: Path, source: str, files: dict[str, Path]) -> tuple[RawRepo, dict]:
    """A throwaway committed repo holding ``files`` (path in the repo -> fixture), and the source's schedule config."""
    repo = tmp_path / source
    for rel, src in files.items():
        (repo / rel).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src, repo / rel)
    _git(repo, "init", "-q")
    _commit(repo)
    return RawRepo(repo), rc.load_config()["sources"][source]["schedule"]


def _pwhl(tmp_path: Path) -> tuple[RawRepo, dict]:
    return _schedule_repo(
        tmp_path, "pwhl_raw", {"pwhl/pwhl_schedule_master.parquet": FIX / "pwhl_schedule_master.parquet"}
    )


def test_pwhl_schedule_dates_take_their_year_from_the_season(tmp_path):
    repo, spec = _pwhl(tmp_path)
    sched = load_schedule(repo, spec)
    # The real file: 500 games, dates such as "Wed, Nov 26" with an END-year season.
    assert sched.height == 500 and sched.get_column("date").null_count() == 0
    bounds = sched.group_by("season").agg(pl.col("date").min().alias("lo"), pl.col("date").max().alias("hi"))
    assert {s: (lo, hi) for s, lo, hi in bounds.iter_rows()} == {
        2024: (dt.date(2024, 1, 1), dt.date(2024, 5, 29)),
        2025: (dt.date(2024, 11, 30), dt.date(2025, 5, 26)),
        2026: (dt.date(2025, 11, 21), dt.date(2026, 5, 20)),
        2027: (dt.date(2026, 12, 5), dt.date(2027, 4, 18)),
    }
    # The two captures carry full dates of their own.
    raw = json.loads(gzip.decompress((FIX / "single" / "pwhl_raw_142.json.gz").read_bytes()))
    final = json.loads(gzip.decompress((FIX / "single" / "pwhl_final_18.json.gz").read_bytes()))
    got = dict(sched.select("id", "date").iter_rows())
    assert got["142"].isoformat() == raw["summary_raw"]["details"]["GameDateISO8601"][:10]
    assert got["18"].isoformat() == final["game_info"][0]["game_date_iso"][:10]
    # "Final", "Final OT" and "Final SO" are all completed; a start time is not.
    done = sched.group_by("season").agg(pl.col("completed").sum())
    assert dict(done.iter_rows()) == {2024: 85, 2025: 102, 2026: 133, 2027: 25}


def test_a_season_labelled_with_the_wrong_year_gives_no_date(tmp_path):
    # Shift every season by one, as a START-year label would: no weekday matches, so no date is invented.
    repo, spec = _pwhl(tmp_path)
    path = repo.root / spec["path"]
    pl.read_parquet(path).with_columns(pl.col("season") - 1).write_parquet(path)
    assert load_schedule(repo, spec).get_column("date").null_count() == 500


#: The manifest fixtures' regular and postseason rows: id -> (season, completed). 823490 was cancelled.
MLB_ROWS = {
    "778563": (2025, True),
    "813024": (2025, True),
    "824445": (2026, True),
    "823490": (2026, False),
    "849817": (2026, True),
    "849799": (2026, True),
}


def test_mlb_manifests_are_read_across_seasons_without_exhibitions(tmp_path):
    files = {f"mlb/raw/manifest/{y}.csv": FIX / "mlb_manifest" / f"{y}.csv" for y in (2025, 2026)}
    repo, spec = _schedule_repo(tmp_path, "mlb_raw", files)
    sched = load_schedule(repo, spec)
    # Spring training, exhibition and All-Star rows are never captured, so they are not owed.
    assert MLB_ROWS == {r[0]: r[1:] for r in sched.select("id", "season", "completed").iter_rows()}
    assert sched.schema["date"] == pl.Date and sched.get_column("date").null_count() == 0


def test_a_season_path_that_matches_nothing_is_an_error(tmp_path):
    repo, spec = _schedule_repo(tmp_path, "mlb_raw", {"README.md": FIX / "README.md"})
    (repo.root / "mlb" / "raw" / "manifest").mkdir(parents=True)
    with pytest.raises(FileNotFoundError, match="season"):
        load_schedule(repo, spec)


def test_a_completed_game_saved_before_it_ended_is_an_error(tmp_path):
    # 849817 (Rays at Guardians, 2026-10-18) is Final in the real manifest; its real capture is a pregame shell.
    raw = "mlb/raw/statsapi/2026"
    files = {f"mlb/raw/manifest/{y}.csv": FIX / "mlb_manifest" / f"{y}.csv" for y in (2025, 2026)}
    files[f"{raw}/824445.json.gz"] = FIX / "single" / "mlb_statsapi_824445.json.gz"
    files[f"{raw}/849817.json.gz"] = FIX / "single" / "mlb_statsapi_849817_unfinished.json.gz"
    repo, spec = _schedule_repo(tmp_path, "mlb_raw", files)
    cfg = rc.source_config("mlb_raw")
    fam = cfg["families"]["statsapi"]
    captured, _ = rc.list_family(repo, fam, [2026])
    found, sigs = rc.check_integrity(
        cfg, "statsapi", fam, repo, load_schedule(repo, spec), captured, ["849817", "824445"]
    )
    (f,) = found
    assert f.severity.value == "error" and f.locator["kind"] == "saved before the game was final"
    assert f.sample == [{"id": "849817", "state": "Preview"}]
    # Its pregame keys never reach the drift check or a baseline.
    assert [gid for gid, _ in sigs] == ["824445"]


#: The schedule fixtures' games of the types the NBA scraper owes: id -> (season, date, completed).
NBA_STATS_ROWS = {
    "0022500001": (2026, dt.date(2025, 10, 21), True),
    "0042500121": (2026, dt.date(2026, 4, 18), True),
    "0052500111": (2026, dt.date(2026, 4, 14), True),
    "0062500001": (2026, dt.date(2025, 12, 16), True),
    "0022600001": (2027, dt.date(2026, 10, 20), True),
    "0062600001": (2027, dt.date(2026, 12, 11), True),
    "0022600438": (2027, dt.date(2026, 12, 26), False),
}


def _nba_stats_repo(tmp_path: Path, extra: dict[str, Path] | None = None) -> tuple[RawRepo, dict]:
    files = {
        f"nba_stats/json/scheduleleaguev2/{y}.json": FIX / "nba_stats_schedule" / f"{y}.json" for y in (2026, 2027)
    }
    return _schedule_repo(tmp_path, "nba_stats_raw", {**files, **(extra or {})})


def test_nba_stats_schedule_keeps_the_games_the_scraper_owes(tmp_path):
    repo, spec = _nba_stats_repo(tmp_path)
    sched = load_schedule(repo, spec)
    # Preseason (0012500001, 0012600009) and All-Star (0032500004) games are saved in some seasons only.
    assert {r[0]: r[1:] for r in sched.select("id", "season", "date", "completed").iter_rows()} == NBA_STATS_ROWS


def test_newest_files_limits_a_per_season_schedule(tmp_path):
    repo, spec = _nba_stats_repo(tmp_path)
    assert load_schedule(repo, {**spec, "newest_files": 1}).get_column("season").unique().to_list() == [2027]


def test_captures_of_games_the_schedule_leaves_out_are_not_orphans(tmp_path):
    pbp = "nba_stats/json/playbyplayv3/2027"
    real = FIX / "single" / "nba_stats_playbyplayv3_0022600433.json.gz"
    repo, _ = _nba_stats_repo(tmp_path, {f"{pbp}/{g}.json": real for g in ("0022600001", "0012600009")})
    fam = rc.source_config("nba_stats_raw")["families"]["playbyplayv3"]
    assert set(rc.list_family(repo, fam, [2026, 2027])[0]) == {"0022600001"}
    # Without the family's pattern the preseason capture is listed, and would read as an orphan.
    assert set(rc.list_family(repo, {**fam, "ids": ""}, [2026, 2027])[0]) == {"0022600001", "0012600009"}


NCAA = FIX / "ncaa"
NCAA_AS_OF = dt.date(2026, 12, 27)
#: Completed 2025-26 men's games whose pages stats.ncaa.org never served whole.
NCAA_MBB_KNOWN = {"6460633", "6481323", "6484874"}


def _ncaa_root(tmp_path: Path) -> Path:
    """A checkouts root with the men's college store's real crosswalks beside the ESPN store's real schedule."""
    root = tmp_path / "checkouts"
    sources = rc.load_config()["sources"]
    xwalk = root / sources["ncaa_mbb_raw"]["checkout"] / "mbb" / "xwalk" / "espn_game_id"
    xwalk.mkdir(parents=True)
    shutil.copyfile(NCAA / "mbb_xwalk_2026.json", xwalk / "2026.json")
    (xwalk / "2027.json").write_bytes(gzip.decompress((NCAA / "mbb_xwalk_2027.json.gz").read_bytes()))
    espn = root / sources["mbb_raw"]["checkout"] / "mbb"
    espn.mkdir(parents=True)
    shutil.copyfile(NCAA / "mbb_schedule_master.parquet", espn / "mbb_schedule_master.parquet")
    for name in ("ncaa_mbb_raw", "mbb_raw"):
        _git(root / sources[name]["checkout"], "init", "-q")
        _commit(root / sources[name]["checkout"])
    return root


def _edit_crosswalk(root: Path, fn) -> None:
    repo = root / rc.load_config()["sources"]["ncaa_mbb_raw"]["checkout"]
    path = repo / "mbb/xwalk/espn_game_id/2027.json"
    path.write_text(json.dumps(fn(json.loads(path.read_text(encoding="utf-8")))), encoding="utf-8")
    _commit(repo)


def _listed(ids) -> dict[str, Entry]:
    return {i: Entry(path=f"{i}.json.gz", name=f"{i}.json.gz", oid="1") for i in ids}


def test_ncaa_contests_take_date_and_result_from_the_espn_schedule(tmp_path):
    cfg, _, sched, seasons = rc._prepare("ncaa_mbb_raw", _ncaa_root(tmp_path), NCAA_AS_OF)
    assert seasons == [2026, 2027]
    own = sched.filter(pl.col("id").is_not_null() & (pl.col("season") == 2027))
    # The real store on 2026-12-26: 2,762 contests, 13 with no ESPN id and so no date.
    assert own.height == 2762 and own.get_column("id").is_unique().all()
    assert own.get_column("date").null_count() == own.filter(~pl.col("completed")).height == 13
    # The parsed game's own line score carries its date.
    parsed = json.loads(gzip.decompress((FIX / "single" / "ncaa_mbb_json_6645197.json.gz").read_bytes()))
    played = dt.datetime.strptime(parsed["linescore"][0]["game_date"][:10], "%m/%d/%Y").date()
    ((date, done),) = own.filter(pl.col("id") == "6645197").select("date", "completed").iter_rows()
    assert done and (date - played).days in (0, 1)  # ESPN dates are UTC
    # ESPN's games the store has no contest for stay, without an id: 8 of 2,757 completed ones.
    lost = sched.filter(pl.col("id").is_null() & pl.col("completed"))
    assert lost.height == 8
    (f,) = rc.check_unlinked(cfg, sched, seasons, NCAA_AS_OF)
    assert f.severity.value == "warn" and f.needs_judgment and f.actual == 8 and f.locator["lost_days"] == []
    assert f.locator["play_feeds"] == {"advertised": 0, "unavailable": 0, "unknown": 8}


def test_days_of_games_the_ncaa_scraper_never_found_are_an_error(tmp_path):
    root = _ncaa_root(tmp_path)
    _, _, before, _ = rc._prepare("ncaa_mbb_raw", root, NCAA_AS_OF)
    lost = set(
        before.filter(pl.col("date").is_between(dt.date(2026, 12, 5), dt.date(2026, 12, 6)))
        .get_column("id")
        .drop_nulls()
    )
    _edit_crosswalk(root, lambda rows: [r for r in rows if r["contest_id"] not in lost])
    cfg, _, sched, seasons = rc._prepare("ncaa_mbb_raw", root, NCAA_AS_OF)
    # Nothing the store lists is missing, so completeness alone is silent.
    captured = _listed(sched.filter(pl.col("season") == 2027).get_column("id").drop_nulls())
    fam = cfg["families"]["raw"]
    assert rc.check_completeness(cfg, "raw", fam, sched, captured, True, [2027], NCAA_AS_OF) == []
    (f,) = rc.check_unlinked(cfg, sched, seasons, NCAA_AS_OF)
    assert f.severity.value == "error" and f.locator["season"] == 2027
    assert f.actual == len(lost) + 8 and f.actual > 2 * f.expected
    # Games newer than freshness_days are left to the scraper's backlog.
    (f,) = rc.check_unlinked(cfg, sched, seasons, dt.date(2026, 12, 9))
    assert f.severity.value == "warn"


def test_one_lost_day_is_an_error_even_under_the_season_limit(tmp_path):
    root = _ncaa_root(tmp_path)
    _, _, before, _ = rc._prepare("ncaa_mbb_raw", root, NCAA_AS_OF)
    day = dt.date(2026, 12, 14)
    lost = set(before.filter(pl.col("date") == day).get_column("id").drop_nulls())
    _edit_crosswalk(root, lambda rows: [r for r in rows if r["contest_id"] not in lost])
    cfg, _, sched, seasons = rc._prepare("ncaa_mbb_raw", root, NCAA_AS_OF)
    (f,) = rc.check_unlinked(cfg, sched, seasons, NCAA_AS_OF)
    assert f.actual == len(lost) + 8 and f.actual < f.expected
    assert f.severity.value == "error" and f.locator["lost_days"] == [str(day)]


def test_a_new_season_is_late_from_its_opener_not_from_last_season(tmp_path):
    cfg, _, sched, _ = rc._prepare("ncaa_mbb_raw", _ncaa_root(tmp_path), NCAA_AS_OF)
    captured = _listed(sched.filter(pl.col("season") == 2026).get_column("id").drop_nulls())
    opener = sched.filter((pl.col("season") == 2027) & pl.col("completed")).get_column("date").min()

    def lag(days: int):
        fam = cfg["families"]["raw"]
        (f,) = rc.check_freshness(cfg, "raw", fam, sched, captured, opener + dt.timedelta(days=days))
        return f

    assert lag(2).severity.value == "info" and lag(2).actual == 2
    assert lag(8).severity.value == "error" and lag(8).actual == 8


def test_an_ncaa_scraper_that_stopped_is_an_error_not_the_off_season(tmp_path):
    root = _ncaa_root(tmp_path)
    _, _, before, _ = rc._prepare("ncaa_mbb_raw", root, NCAA_AS_OF)
    gone = set(before.filter(pl.col("date") > dt.date(2026, 12, 12)).get_column("id").drop_nulls())
    _edit_crosswalk(root, lambda rows: [r for r in rows if r["contest_id"] not in gone])
    cfg, _, sched, _ = rc._prepare("ncaa_mbb_raw", root, NCAA_AS_OF)
    captured = _listed(sched.get_column("id").drop_nulls())
    as_of = dt.date(2026, 12, 23)
    (f,) = rc.check_freshness(cfg, "raw", cfg["families"]["raw"], sched, captured, as_of)
    assert f.severity.value == "error" and f.actual == 10
    # Without the second source the same store reads as the off-season.
    alone = sched.filter(pl.col("id").is_not_null())
    (g,) = rc.check_freshness(cfg, "raw", cfg["families"]["raw"], alone, captured, as_of)
    assert g.severity.value == "info" and "off-season" in g.message


def test_known_missing_games_are_the_only_ones_excused(tmp_path):
    cfg, _, sched, _ = rc._prepare("ncaa_mbb_raw", _ncaa_root(tmp_path), NCAA_AS_OF)
    assert set(cfg["known_missing"]) == NCAA_MBB_KNOWN and all(cfg["known_missing"].values())
    fam = cfg["families"]["raw"]
    due = set(sched.filter((pl.col("season") == 2026) & pl.col("completed")).get_column("id").drop_nulls())
    assert NCAA_MBB_KNOWN < due and len(due) == 6
    run = lambda c, ids: rc.check_completeness(c, "raw", fam, sched, _listed(ids), True, [2026], NCAA_AS_OF)  # noqa: E731
    assert run(cfg, due - NCAA_MBB_KNOWN) == []
    (f,) = run({**cfg, "known_missing": {}}, due - NCAA_MBB_KNOWN)
    assert {r["id"] for r in f.sample} == NCAA_MBB_KNOWN
    other = min(due - NCAA_MBB_KNOWN)
    (f,) = run(cfg, due - NCAA_MBB_KNOWN - {other})
    assert (f.expected, f.actual) == (3, 2)  # the excused three are neither owed nor counted as captured
    assert [r["id"] for r in f.sample] == [other]


def test_a_link_needs_the_second_schedule(tmp_path):
    root = _ncaa_root(tmp_path)
    # Move the fixture outside the search root. Git objects are read-only on Windows.
    (root / rc.load_config()["sources"]["mbb_raw"]["checkout"]).rename(tmp_path / "offline-mbb")
    (f,) = rc.run_source("ncaa_mbb_raw", root=root, as_of=NCAA_AS_OF)
    assert f.severity.value == "error" and "linked source mbb_raw (sportsdataverse/hoopR-mbb-raw)" in f.message
    repo = RawRepo(root / rc.load_config()["sources"]["ncaa_mbb_raw"]["checkout"])
    with pytest.raises(ValueError, match="mbb_raw"):
        load_schedule(repo, rc.load_config()["sources"]["ncaa_mbb_raw"]["schedule"])


def test_ncaa_football_keeps_its_own_dates_and_adds_espns_unlisted_games(tmp_path):
    files = {"mfb/schedules/parquet/2027.parquet": NCAA / "mfb_schedule_2027.parquet"}
    repo, spec = _schedule_repo(tmp_path, "ncaa_mfb_raw", files)
    espn, espn_spec = _schedule_repo(
        tmp_path, "cfb_raw", {"cfb/cfb_schedule_master.parquet": NCAA / "cfb_schedule_master.parquet"}
    )
    linked = load_schedule(espn, espn_spec)
    sched = load_schedule(repo, spec, linked=linked)
    own = sched.filter(pl.col("id").is_not_null())
    # Two rows a game (one per team) become one; FCS games ESPN's FBS file lacks keep their own date and result.
    assert own.height == 42 and own.get_column("completed").all() and own.get_column("date").null_count() == 0
    fcs = own.filter(~pl.col("espn_game_id").is_in(linked.get_column("id").implode()).fill_null(False))
    assert fcs.height > 0
    # stats.ncaa.org files the 2026 season as 2027, so ESPN's season is shifted to match.
    assert sched.get_column("season").unique().to_list() == [2027]
    # An FCS game is ours alone, so it never counts towards the share of ESPN's games we have.
    assert not fcs.get_column("linked_completed").any()
    unlisted = sched.filter(pl.col("id").is_null())
    assert unlisted.height == linked.height - (own.height - fcs.height)
    assert unlisted.filter(~pl.col("completed")).height > 0  # bowls still to come


def test_linked_feed_availability_never_excuses_a_missing_contest(tmp_path):
    root = _ncaa_root(tmp_path)
    repo = root / rc.load_config()["sources"]["mbb_raw"]["checkout"]
    path = repo / "mbb/mbb_schedule_master.parquet"
    # These four unlinked finals also had unavailable play feeds on Dec 28.
    unavailable = ["401920378", "401921153", "401929181", "401929413"]
    pl.read_parquet(path).with_columns(
        play_by_play_available=pl.when(pl.col("game_id").cast(pl.Int64).cast(pl.String).is_in(unavailable)).then(False)
    ).write_parquet(path)
    _commit(repo)
    cfg, _, sched, seasons = rc._prepare("ncaa_mbb_raw", root, NCAA_AS_OF)
    (finding,) = rc.check_unlinked(cfg, sched, seasons, NCAA_AS_OF)
    assert finding.actual == 8
    assert finding.locator["play_feeds"] == {"advertised": 0, "unavailable": 4, "unknown": 4}


@pytest.mark.parametrize("same_contest", [True, False])
def test_disputed_contest_links_do_not_claim_a_game(tmp_path, same_contest):
    root = _ncaa_root(tmp_path)
    cfg, _, sched, _ = rc._prepare("ncaa_mbb_raw", root, NCAA_AS_OF)
    games = sched.filter((pl.col("season") == 2027) & pl.col("completed") & pl.col("id").is_not_null())
    first, second = games.sort("date", "id").head(2).to_dicts()
    conflict = {
        "contest_id": first["id"] if same_contest else second["id"],
        "espn_game_id": second["espn_game_id"] if same_contest else first["espn_game_id"],
    }
    _edit_crosswalk(root, lambda rows: [*rows, conflict])
    _, _, sched, seasons = rc._prepare("ncaa_mbb_raw", root, NCAA_AS_OF)
    findings = rc.check_unlinked(cfg, sched, seasons, NCAA_AS_OF)
    assert findings[0].locator["kind"] == "ambiguous_link"
    assert findings[0].severity.value == "error"
    assert first["id"] in {r["id"] for r in findings[0].sample}
    assert sched.filter((pl.col("espn_game_id") == first["espn_game_id"]) & pl.col("id").is_null()).height == 1
    assert findings[1].actual > 8


def test_disputed_contest_remains_visible_in_an_earlier_season(tmp_path):
    root = _ncaa_root(tmp_path)
    cfg, _, sched, _ = rc._prepare("ncaa_mbb_raw", root, NCAA_AS_OF)
    games = sched.filter((pl.col("season") == 2026) & pl.col("completed") & pl.col("id").is_not_null())
    game = games.sort("id").row(0, named=True)
    claim = {"contest_id": game["id"], "espn_game_id": game["espn_game_id"]}
    _edit_crosswalk(root, lambda rows: [*rows, claim, claim])
    _, _, sched, _ = rc._prepare("ncaa_mbb_raw", root, NCAA_AS_OF)
    disputed = sched.filter(pl.col("id") == game["id"])
    assert disputed["season"].sort().to_list() == [2026, 2027]
    assert disputed["espn_game_id"].null_count() == 2
    finding = rc.check_unlinked(cfg, sched, [2026], NCAA_AS_OF)[0]
    assert finding.locator["kind"] == "ambiguous_link"
    assert finding.severity.value == "error"
    assert finding.sample == [{"id": game["id"], "season": 2026}]


def test_wrong_season_cannot_supply_completion_or_hide_a_lost_game(tmp_path):
    from tools.validation.raw_repo import link_schedule

    root = _ncaa_root(tmp_path)
    _, _, sched, _ = rc._prepare("ncaa_mbb_raw", root, NCAA_AS_OF)
    row = sched.filter((pl.col("season") == 2027) & pl.col("completed") & pl.col("id").is_not_null()).head(1)
    linked = row.select(pl.col("espn_game_id").alias("id"), "season", "date", "completed")
    own = row.select("id", "season", "date", "completed", "espn_game_id").with_columns(
        season=pl.col("season") - 1, date=pl.lit(None, dtype=pl.Date), completed=pl.lit(False)
    )
    joined = link_schedule(own, linked, "espn_game_id")
    assert joined.filter(pl.col("id").is_not_null())["date"].item() is None
    assert joined.filter(pl.col("id").is_null())["linked_completed"].item()


def test_unlisted_contests_retain_warning_and_show_raw_years_missing_crosswalks(tmp_path):
    files = {
        "mbb/xwalk/espn_game_id/2026.json": NCAA / "mbb_xwalk_2026.json",
        "mbb/raw/2027/6634733.json.gz": FIX / "single/ncaa_mbb_raw_6634733.json.gz",
    }
    repo, _ = _schedule_repo(tmp_path, "ncaa_mbb_raw", files)
    cfg, _, schedule, _ = rc._prepare("ncaa_mbb_raw", _ncaa_root(tmp_path), NCAA_AS_OF)
    prior = schedule.filter(pl.col("season") == 2026)
    captured = _listed([*prior["id"].drop_nulls(), "6634733", "6645197"])
    (finding,) = rc.check_completeness(
        cfg, "json", cfg["families"]["json"], prior, captured, False, [2026], NCAA_AS_OF, repo=repo
    )
    assert finding.severity.value == "warn" and finding.metric == 2
    assert finding.locator["raw_without_crosswalk"] == {"2027": 1}
    assert finding.locator["matched_ids"] == finding.locator["remaining_ids"] == 1


@pytest.mark.parametrize("state", [None, "", False])
def test_missing_nested_final_status_cannot_certify_mlb_capture(tmp_path, state):
    path = "mlb/raw/statsapi/2026/824445.json.gz"
    repo, _ = _schedule_repo(tmp_path, "mlb_raw", {path: FIX / "single" / "mlb_statsapi_824445.json.gz"})

    def damage(payload):
        payload["gameData"]["status"]["abstractGameState"] = state
        return payload

    _rewrite(tmp_path / "mlb_raw" / path, damage)
    _commit(tmp_path / "mlb_raw")
    cfg = rc.source_config("mlb_raw")
    fam = cfg["families"]["statsapi"]
    captured, _ = rc.list_family(repo, fam, [2026])
    found, sigs = rc.check_integrity(cfg, "statsapi", fam, repo, pl.DataFrame(), captured, ["824445"])
    assert [f.locator["kind"] for f in found] == ["missing game state"]
    assert not sigs


def test_conflicting_id_is_not_hidden_by_the_first_path(root, tmp_path):
    family = rc.source_config("nfl_raw")["families"]["espn"]
    paths = [["header", "id"], ["gameId"]]
    config = _config(tmp_path, families={"espn": {**family, "id_paths": paths}})
    _rewrite(root / "nfl-raw" / ESPN / "401873119.json.gz", lambda d: {**d, "gameId": 401873120})
    _rewrite(root / "nfl-raw" / ESPN / "401873121.json.gz", lambda d: {**d, "gameId": 401873121})
    _commit(root / "nfl-raw")
    found = _run(root, config, tmp_path / "none")
    (err,) = _by(found, "raw_integrity", "error")
    assert err.locator["kind"] == "conflicting game ids"
    assert err.sample == [{"id": "401873119", "inside": ["401873119", "401873120"]}]
    assert _by(found, "raw_coverage")[0].locator["families"]["espn"]["parsed"] == 4


def test_missing_shield_crosswalk_cannot_certify_file_identity(root, tmp_path):
    _set_rows(root, lambda r: r["game_id"] == "2026_15_SF_LAC", status="STATUS_FINAL", shield_game_id=None)
    shield = rc.source_config("nfl_raw")["families"]["shield"]
    config = _config(tmp_path, families={"shield": shield})
    found = _run(root, config, tmp_path / "none", as_of=dt.date(2026, 12, 22))
    (err,) = _by(found, "raw_integrity", "error")
    assert err.locator["kind"] == "missing schedule game id"
    assert err.sample == [{"id": "2026_15_SF_LAC", "column": "shield_game_id"}]


@pytest.mark.parametrize("replacement", [None, "truncated", {}])
def test_unusable_play_rows_do_not_evade_required_keys(replacement):
    payload = json.loads(gzip.decompress((FIX / "single" / "nhl_raw_2026020532.json.gz").read_bytes()))
    cfg, baseline = rc.source_config("nhl_raw"), rc.load_baseline("nhl_raw")
    for damage in ([replacement, *payload["all_plays"][1:]], [replacement]):
        sig = rc.signature({**payload, "all_plays": damage})
        found = rc.check_schema_drift(cfg, "raw", [("2026020532", sig)], baseline)
        assert any(f.locator["kind"] == "missing key" for f in _errors(found))


def test_wrong_game_cannot_refresh_even_with_schema_override(setup):
    root, config, baselines = setup
    path = rc.baseline_path("nfl_fx", baselines)
    original = path.read_bytes()
    store = root / "nfl-raw" / ESPN
    shutil.copyfile(store / "401873119.json.gz", store / "401873120.json.gz")
    _commit(root / "nfl-raw")
    assert _refresh(root, config, baselines, accept_worse=True) == 3
    assert path.read_bytes() == original


def test_no_completed_game_cannot_seed_or_replace_a_baseline(setup, tmp_path):
    root, config, baselines = setup
    path = rc.baseline_path("nfl_fx", baselines)
    before = path.read_bytes()
    _set_rows(root, lambda r: True, status="STATUS_SCHEDULED")
    assert _refresh(root, config, baselines, accept_worse=True) == 3
    assert path.read_bytes() == before
    fresh = tmp_path / "new"
    assert _refresh(root, config, fresh) == 3
    assert not rc.baseline_path("nfl_fx", fresh).exists()
