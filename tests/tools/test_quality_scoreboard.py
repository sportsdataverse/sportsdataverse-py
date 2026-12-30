"""Checks for quality_scoreboard.py: the ratchet must fail on a regression and pass on noise."""

import importlib.util
import json
import shutil
from pathlib import Path

import pytest
import yaml


_spec = importlib.util.spec_from_file_location(
    "quality_scoreboard", Path(__file__).resolve().parents[2] / "tools" / "quality_scoreboard.py"
)
qs = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(qs)


def snap(**values):
    better = {
        "lint_likely_bugs": "lower",
        "coverage_handwritten_percent": "higher",
        "coverage_cfb_pbp_percent": "higher",
        "modules_never_run_by_tests": "lower",
        "handwritten_lines": "info",
    }
    return {
        "commit": "abc1234",
        "measured_at": "2026-10-08T00:00:00+00:00",
        "metrics": {k: {"value": v, "better": better[k], "label": k} for k, v in values.items()},
    }


def test_repairs_are_explicit_at_commit_time():
    root = Path(__file__).resolve().parents[2]
    config = qs.tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))["tool"]["ruff"]
    assert not config.get("fix") and not config.get("fix-only")
    repos = yaml.safe_load((root / ".pre-commit-config.yaml").read_bytes())["repos"]
    hooks = [hook for repo in repos for hook in repo["hooks"] if hook["id"] == "ruff-check"]
    assert len(hooks) == 1
    assert "--fix" in hooks[0]["args"]


@pytest.mark.parametrize(
    "args",
    [
        ("--fix",),
        ("--fix-only",),
        ("--config", "fix = true"),
        ("--config", "fix-only = true"),
        ("--output-file", "sportsdataverse/__init__.py"),
        ("--select", "--fix"),
    ],
)
def test_scoreboard_rejects_writing_options_before_invoking_ruff(tmp_path, args):
    with pytest.raises(ValueError, match="Ruff"):
        qs.ruff_diagnostics(tmp_path, *args)


def test_scoreboard_keeps_source_intact_even_with_local_fix_settings(tmp_path):
    root = Path(__file__).resolve().parents[2]
    source = Path("sportsdataverse/_common/__init__.py")
    target = tmp_path / source
    target.parent.mkdir(parents=True)
    shutil.copyfile(root / source, target)
    (tmp_path / "pyproject.toml").write_text(
        '[tool.ruff]\ntarget-version = "py310"\nfix-only = true\nfix = true\n', encoding="utf-8"
    )
    qs.measure_lint(tmp_path, {source.as_posix(): target})
    assert target.read_bytes() == (root / source).read_bytes()


def test_lint_family_keeps_lookalike_codes_apart():
    assert qs.lint_family("C901") == "C901"
    assert qs.lint_family("C417") == "C4"
    assert qs.lint_family("RUF005") == "RUF"
    assert qs.lint_family("PLR0912") == "PLR0912"
    assert qs.lint_family("PLR2004") is None  # magic numbers are not tracked
    assert qs.lint_family("E501") is None


def test_noqa_for_a_rule_not_run_is_not_called_stale():
    assert qs.noqa_bucket("Unused `noqa` directive (non-enabled: `E712`)") == "NOQA_NOT_RUN"
    assert qs.noqa_bucket("Unused `noqa` directive (unused: `F401`)") == "NOQA_STALE"
    assert qs.noqa_bucket("Unused `noqa` directive (unused: `F401`; non-enabled: `E712`)") == "NOQA_STALE"
    assert qs.noqa_bucket("Unused `noqa` directive (unknown: `X999`)") == "NOQA_STALE"


def test_unchanged_snapshot_passes():
    base = snap(lint_likely_bugs=15, coverage_handwritten_percent=84.87, handwritten_lines=239581)
    assert qs.compare(base, base) == []


def test_more_lint_findings_is_a_regression():
    regressions = qs.compare(snap(lint_likely_bugs=15), snap(lint_likely_bugs=16))
    assert regressions == ["lint_likely_bugs: 15 -> 16"]


def test_coverage_drop_within_noise_passes_but_beyond_noise_fails():
    base = snap(coverage_handwritten_percent=84.87)
    assert qs.compare(base, snap(coverage_handwritten_percent=84.80)) == []
    assert qs.compare(base, snap(coverage_handwritten_percent=84.50)) == ["coverage_handwritten_percent: 84.87 -> 84.5"]


def test_hotspot_coverage_has_the_same_noise_tolerance_but_counts_stay_strict():
    base = snap(coverage_cfb_pbp_percent=92.62, modules_never_run_by_tests=0)
    assert qs.compare(base, snap(coverage_cfb_pbp_percent=92.55, modules_never_run_by_tests=0)) == []
    assert qs.compare(base, snap(coverage_cfb_pbp_percent=92.4, modules_never_run_by_tests=0)) == [
        "coverage_cfb_pbp_percent: 92.62 -> 92.4"
    ]
    assert qs.compare(base, snap(coverage_cfb_pbp_percent=92.62, modules_never_run_by_tests=1)) == [
        "modules_never_run_by_tests: 0 -> 1"
    ]


def _cov_entry(covered: int, total: int) -> dict:
    return {"summary": {"covered_lines": covered, "num_statements": total}}


def test_measure_coverage_normalises_paths_and_finds_never_run_modules_and_hotspots(tmp_path):
    report = tmp_path / "coverage.json"
    report.write_text(
        json.dumps(
            {
                "files": {
                    "sportsdataverse\\cfb\\cfb_pbp.py": _cov_entry(90, 100),  # Windows path from a local run
                    "sportsdataverse/dead.py": _cov_entry(0, 20),
                    "sportsdataverse/empty.py": _cov_entry(0, 0),  # no statements: not "never run"
                    "sportsdataverse/nba/nba_espn_ext.py": _cov_entry(0, 500),  # generated: not hand-written
                }
            }
        ),
        encoding="utf-8",
    )
    files = {rel: tmp_path / rel for rel in ["sportsdataverse/cfb/cfb_pbp.py", "sportsdataverse/dead.py"]}
    cov = qs.measure_coverage(report, files)
    assert cov == {
        "percent": 75.0,
        "never_run": ["sportsdataverse/dead.py"],
        "hotspots": {"sportsdataverse/cfb/cfb_pbp.py": 90.0},
    }


def test_measure_size_counts_spans_over_the_thresholds_and_reports_unparsable_files(tmp_path):
    long_fn = "def f():\n" + "    x = 1\n" * 100  # 101 lines: over 100, not over 200
    (tmp_path / "long.py").write_text(long_fn + "\n\ndef g():\n    pass\n", encoding="utf-8")
    (tmp_path / "broken.py").write_text("def (:\n", encoding="utf-8")
    size = qs.measure_size({"long.py": tmp_path / "long.py", "broken.py": tmp_path / "broken.py"})
    assert size["functions_over_100"] == 1
    assert size["functions_over_200"] == 0
    assert size["unparsable"] == ["broken.py"]
    assert size["longest_functions"][0] == "101 lines  long.py:1 f"


def test_info_metrics_never_fail_but_a_dropped_metric_does():
    base = snap(handwritten_lines=1000, coverage_handwritten_percent=84.87)
    assert qs.compare(base, snap(handwritten_lines=5000, coverage_handwritten_percent=84.87)) == []
    assert qs.compare(base, snap(handwritten_lines=5000)) == [
        "coverage_handwritten_percent: 84.87 -> not measured (a tracked metric cannot be dropped)"
    ]


def test_cli_compares_two_saved_snapshots_without_measuring(tmp_path, monkeypatch, capsys):
    import json
    import sys

    base, loose = tmp_path / "base.json", tmp_path / "loose.json"
    base.write_text(json.dumps(snap(lint_likely_bugs=15)), encoding="utf-8")
    loose.write_text(json.dumps(snap(lint_likely_bugs=20)), encoding="utf-8")
    monkeypatch.setattr(sys, "argv", ["scoreboard", "--check", "--baseline", str(base), "--current", str(loose)])
    assert qs.main() == 1
    assert "SCOREBOARD FAILED" in capsys.readouterr().out
    monkeypatch.setattr(sys, "argv", ["scoreboard", "--check", "--baseline", str(base), "--current", str(base)])
    assert qs.main() == 0
    assert capsys.readouterr().out.rstrip().endswith("SCOREBOARD OK: no metric regressed")


def test_mypy_scope_separates_library_modules_from_other_targets(tmp_path, monkeypatch):
    pkg = tmp_path / "sportsdataverse"
    pkg.mkdir()
    for name in ("checked", "unchecked", "nba_espn_ext"):
        (pkg / f"{name}.py").write_text("", encoding="utf-8")
    (tmp_path / "pyproject.toml").write_text(
        '[tool.mypy]\nfiles = ["sportsdataverse/checked.py", "./sportsdataverse/checked.py", '
        '"tools/cli.py", "sportsdataverse/nba_espn_ext.py"]\n',
        encoding="utf-8",
    )
    monkeypatch.setattr(qs, "lint_diagnostics", lambda *args: [])
    report = qs.snapshot(tmp_path, None)
    assert report["metrics"]["mypy_checked_files"]["value"] == 4
    assert report["metrics"]["mypy_handwritten_files"]["value"] == 1
    assert report["details"]["handwritten_files_outside_mypy"] == ["sportsdataverse/unchecked.py"]


def test_generated_marker_is_detected_only_in_the_header(tmp_path):
    pkg = tmp_path / "sportsdataverse"
    pkg.mkdir()
    (pkg / "made.py").write_text(f"# {qs.CODEGEN_MARKER}.\nx = 1\n", encoding="utf-8")
    (pkg / "mentions.py").write_text('"""Wraps the generated wrappers."""\n' + "\n" * 12 + f"# {qs.CODEGEN_MARKER}\n")
    (pkg / "nba_espn_ext.py").write_text("x = 1\n", encoding="utf-8")
    assert sorted(qs.handwritten_files(tmp_path)) == ["sportsdataverse/mentions.py"]


# --- sync PRs: a metric fails only when it is worse than EVERY baseline (base + upstream) ---------
def _named(commit, **values):
    s = snap(**values)
    s["commit"] = commit
    return s


def test_a_worse_metric_the_upstream_baseline_allows_passes():
    base, upstream = _named("base", lint_likely_bugs=15), _named("upstream", lint_likely_bugs=20)
    assert qs.compare(base, snap(lint_likely_bugs=18), upstream) == []
    assert qs.compare(base, snap(lint_likely_bugs=20), upstream) == []


def test_without_an_upstream_baseline_the_same_metric_fails():
    """An ordinary task PR gets no upstream baseline from the workflow, so no allowance."""
    assert qs.compare(_named("base", lint_likely_bugs=15), snap(lint_likely_bugs=18)) == ["lint_likely_bugs: 15 -> 18"]


def test_a_metric_worse_than_both_baselines_fails_against_the_closer_one():
    base, upstream = _named("base", lint_likely_bugs=15), _named("upstream", lint_likely_bugs=20)
    assert qs.compare(base, snap(lint_likely_bugs=21), upstream) == [
        "lint_likely_bugs: 20 -> 21 (vs baseline upstream)"
    ]


def test_higher_is_better_metrics_use_their_own_direction():
    base = _named("base", coverage_handwritten_percent=85.0)
    upstream = _named("upstream", coverage_handwritten_percent=84.0)
    assert qs.compare(base, snap(coverage_handwritten_percent=84.0), upstream) == []
    assert qs.compare(base, snap(coverage_handwritten_percent=84.0)) == ["coverage_handwritten_percent: 85.0 -> 84.0"]
    assert qs.compare(base, snap(coverage_handwritten_percent=83.5), upstream) == [
        "coverage_handwritten_percent: 84.0 -> 83.5 (vs baseline upstream)"
    ]
    # an upstream that is STRICTER than the base takes nothing away: the base still allows 84.95
    assert (
        qs.compare(base, snap(coverage_handwritten_percent=84.95), _named("up", coverage_handwritten_percent=90.0))
        == []
    )


def test_an_upstream_that_does_not_track_a_metric_gives_no_allowance_for_it():
    base, upstream = _named("base", modules_never_run_by_tests=0), _named("upstream", lint_likely_bugs=99)
    assert qs.compare(base, snap(modules_never_run_by_tests=1), upstream) == [
        "modules_never_run_by_tests: 0 -> 1 (vs baseline base)"
    ]


def test_cli_takes_baseline_more_than_once(tmp_path, monkeypatch, capsys):
    import sys

    base, upstream, now = tmp_path / "base.json", tmp_path / "up.json", tmp_path / "now.json"
    base.write_text(json.dumps(_named("base", lint_likely_bugs=15)), encoding="utf-8")
    upstream.write_text(json.dumps(_named("upstream", lint_likely_bugs=20)), encoding="utf-8")
    now.write_text(json.dumps(snap(lint_likely_bugs=18)), encoding="utf-8")
    argv = ["scoreboard", "--check", "--baseline", str(base), "--current", str(now)]
    monkeypatch.setattr(sys, "argv", argv)
    assert qs.main() == 1
    capsys.readouterr()
    monkeypatch.setattr(sys, "argv", [*argv, "--baseline", str(upstream)])
    assert qs.main() == 0
    out = capsys.readouterr().out
    assert "| lint_likely_bugs | 15 (+3, WORSE) | 20 (-2, better) | 18 | allowed by upstream upstream |" in out


def test_with_two_baselines_each_row_shows_the_change_against_both(capsys):
    """What an upstream allowance absorbs stays visible: the base column still reads WORSE."""
    base = _named("devel-cfb", lint_likely_bugs=104, coverage_handwritten_percent=85.0)
    upstream = _named("devel-test-harness", lint_likely_bugs=112, coverage_handwritten_percent=84.0)
    capsys.readouterr()
    assert qs.compare(base, snap(lint_likely_bugs=112, coverage_handwritten_percent=85.0), upstream) == []
    out = capsys.readouterr().out
    assert "| Metric | Base | Upstream | Now | Status |" in out
    assert (
        "| lint_likely_bugs | 104 (+8, WORSE) | 112 (+0, same) | 112 | allowed by upstream devel-test-harness |" in out
    )
    assert "| coverage_handwritten_percent | 85.0 (+0.0, same) | 84.0 (+1.0, better) | 85.0 | same |" in out


def test_a_metric_the_base_tracks_cannot_be_dropped_even_if_the_upstream_lacks_it():
    base = _named("base", lint_likely_bugs=15, modules_never_run_by_tests=0)
    upstream = _named("upstream", lint_likely_bugs=15)
    assert qs.compare(base, snap(lint_likely_bugs=15), upstream) == [
        "modules_never_run_by_tests: 0 -> not measured (a tracked metric cannot be dropped)"
    ]
    # a metric only the upstream tracks is not the base's to keep
    assert qs.compare(upstream, snap(lint_likely_bugs=15), base) == []


def test_single_baseline_header_stays_on_one_line(capsys):
    qs.compare(_named("base", lint_likely_bugs=1), snap(lint_likely_bugs=1))
    assert capsys.readouterr().out.startswith("Baseline base (2026-10-08T00:00:00+00:00)  vs  now abc1234\n")


def test_mypy_target_swap_cannot_hide_behind_counts_or_upstream():
    base = dict(snap(), details={"mypy_targets": ["a.py", "b.py"]})
    swapped = dict(snap(), details={"mypy_targets": ["a.py", "c.py"]})
    assert qs.compare(base, swapped, swapped) == ["Removed mypy targets: b.py"]
    assert qs.compare(base, snap()) == ["Removed mypy targets: a.py, b.py"]
    assert not qs.compare(snap(), base)  # pre-inventory baseline
    assert not qs.compare(base, dict(snap(), details={"mypy_targets": ["b.py", "c.py", "a.py"]}))


def test_only_base_can_preapprove_exact_mypy_replacement(capsys):
    original = dict(snap(), details={"mypy_targets": ["a.py", "b.py"]})
    approval = {"mypy_target_replacements": {"a.py": "new.py"}}
    base = dict(snap(), details={**original["details"], **approval})
    candidate = dict(snap(), details={"mypy_targets": ["new.py", "b.py"], **approval})
    # Neither the candidate nor an eligible upstream can grant its own exception.
    assert qs.compare(original, candidate, candidate) == ["Removed mypy targets: a.py"]
    assert not qs.compare(base, original)
    assert not qs.compare(base, candidate)
    assert not qs.compare(base, candidate, candidate)
    assert "a.py -> new.py" in capsys.readouterr().out
    other = dict(snap(), details={"mypy_targets": ["other.py", "b.py"]})
    assert qs.compare(base, other, other) == ["Removed mypy targets: a.py"]
    assert qs.compare(base, dict(snap(), details={"mypy_targets": ["new.py"]})) == ["Removed mypy targets: b.py"]


def test_mypy_replacement_cannot_reuse_a_target_or_lower_a_metric():
    now = dict(snap(lint_likely_bugs=2), details={"mypy_targets": ["new.py", "b.py"]})
    for invalid in ({"a.py": "b.py"}, {"a.py": "new.py", "b.py": "new.py"}, {"unknown": "new.py"}, ["a.py"]):
        base = dict(snap(), details={"mypy_targets": ["a.py", "b.py"], "mypy_target_replacements": invalid})
        assert qs.compare(base, now)[0].startswith("Invalid mypy_target_replacements")
    base = dict(
        snap(lint_likely_bugs=1),
        details={"mypy_targets": ["a.py", "b.py"], "mypy_target_replacements": {"a.py": "new.py"}},
    )
    assert qs.compare(base, now) == ["lint_likely_bugs: 1 -> 2"]


@pytest.mark.parametrize("merged_paths", [False, True], ids=["new-path", "merged-paths-stale-counts"])
def test_protect_mypy_additions_updates_only_inventory_and_floors(tmp_path, merged_paths):
    package = tmp_path / "sportsdataverse"
    package.mkdir()
    old, new = "sportsdataverse/old.py", "sportsdataverse/new.py"
    for name in (old, new):
        (tmp_path / name).touch()
    board = tmp_path / "baseline/scoreboard-devel.json"
    board.parent.mkdir()
    data = {
        "metrics": {"mypy_checked_files": {"value": 1}, "mypy_handwritten_files": {"value": 1}, "other": {"value": 4}},
        "details": {"mypy_targets": [old, new] if merged_paths else [old], "other": "keep"},
    }
    board.write_text(json.dumps(data), encoding="utf-8")

    def refresh(names):
        (tmp_path / "pyproject.toml").write_text("[tool.mypy]\nfiles = " + json.dumps(names), encoding="utf-8")
        qs.protect_mypy_additions(tmp_path)

    refresh([old, new])
    saved = board.read_bytes()
    result = json.loads(saved)
    assert result["details"]["mypy_targets"] == sorted([old, new])
    assert result["details"]["other"] == "keep"
    assert result["metrics"] == {
        "mypy_checked_files": {"value": 2},
        "mypy_handwritten_files": {"value": 2},
        "other": {"value": 4},
    }
    refresh([new, old])
    for invalid in ([new], [old, new, new], [old, new, "missing.py"]):
        with pytest.raises(ValueError):
            refresh(invalid)
    assert board.read_bytes() == saved
    result["metrics"]["mypy_handwritten_files"]["value"] = 3
    board.write_text(json.dumps(result), encoding="utf-8")
    with pytest.raises(ValueError, match="refusing to lower"):
        refresh([old, new])
    assert json.loads(board.read_bytes()) == result


def test_topic_check_protects_destination_paths_without_using_its_numeric_floors(tmp_path, monkeypatch):
    import sys

    topic, destination, now = [tmp_path / name for name in ("topic", "destination", "current")]
    topic.write_text(json.dumps(_named("topic", lint_likely_bugs=15)), encoding="utf-8")
    protected = dict(_named("destination", lint_likely_bugs=10), details={"mypy_targets": ["a", "b"]})
    destination.write_text(json.dumps(protected), encoding="utf-8")
    current = dict(snap(lint_likely_bugs=14), details={"mypy_targets": ["a", "c"]})
    now.write_text(json.dumps(current), encoding="utf-8")
    argv = ["scoreboard", "--check", "--baseline", str(topic), "--current", str(now)]
    monkeypatch.setattr(sys, "argv", argv)
    assert qs.main() == 0
    monkeypatch.setattr(sys, "argv", [*argv, "--protected-inventory", str(destination)])
    assert qs.main() == 1
    protected["details"]["mypy_target_replacements"] = {"b": "c"}
    destination.write_text(json.dumps(protected), encoding="utf-8")
    assert qs.main() == 0


def test_proposed_main_baseline_is_an_independent_requirement(tmp_path, monkeypatch):
    import sys

    # A concurrent merge can fit the old allowance and still fail the new one.
    def write(name, value):
        path = tmp_path / name
        path.write_text(json.dumps(snap(lint_likely_bugs=value)), encoding="utf-8")
        return str(path)

    old, strict = write("old", 137), write("strict", 136)

    def check(base, current, candidate):
        monkeypatch.setattr(
            sys,
            "argv",
            ["scoreboard", "--check", "--baseline", base, "--current", current, "--candidate-baseline", candidate],
        )
        return qs.main()

    assert check(old, old, strict) == 1
    assert check(strict, old, old) == 1
    assert check(old, strict, strict) == 0


def test_reconciliation_preserves_both_limits_and_both_inventories(tmp_path, monkeypatch, capsys):
    import sys

    def write(name, complexity, branches, paths):
        snapshot = {
            "metrics": {
                "complexity": qs.metric(complexity, "lower", "complexity"),
                "branches": qs.metric(branches, "lower", "branches"),
                "mypy_checked_files": qs.metric(len(paths), "higher", "checked"),
            },
            "details": {"mypy_targets": paths},
        }
        (tmp_path / name).write_text(json.dumps(snapshot), encoding="utf8")

    write("base", 26, 46, ["a"])
    write("incoming", 91, 9, ["b"])
    write("combined", 27, 9, ["b"])
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "argv", ["scoreboard", "--reconcile", "base", "incoming", "--current", "combined"])
    before = {p: p.read_bytes() for p in tmp_path.iterdir()}
    assert qs.main() == 1
    result = capsys.readouterr()
    assert "complexity: combined 27 misses 26" in result.err
    assert "Missing protected path: a" in result.err
    assert {p: p.read_bytes() for p in tmp_path.iterdir()} == before
    write("combined", 26, 9, ["a", "b"])
    assert qs.main() == 0
    combined = json.loads(Path("combined").read_text())
    combined["metrics"]["mypy_checked_files"]["value"] = 1
    Path("combined").write_text(json.dumps(combined))
    assert qs.main() == 1
    assert "2 distinct protected paths" in capsys.readouterr().err
    combined["details"]["mypy_targets"].append("a")
    assert any("Duplicate" in issue for issue in qs.reconcile(combined, combined, combined))
    historical = {"metrics": combined["metrics"], "details": {}}
    assert "base: no protected mypy target inventory" in qs.reconcile(historical, combined, combined)


def test_reconcile_rejects_corrupted_inventories_on_either_side():
    import copy

    snapshot = json.loads((Path(qs.__file__).parents[1] / "baseline/scoreboard-devel.json").read_bytes())
    assert not qs.reconcile(snapshot, snapshot, snapshot)
    for side in range(3):
        boards = [copy.deepcopy(snapshot) for _ in range(3)]
        paths = boards[side]["details"]["mypy_targets"]
        paths.append(paths[0])
        assert any("Duplicate" in message for message in qs.reconcile(*boards))
        paths[-1] = None
        assert any("invalid protected" in message for message in qs.reconcile(*boards))
        boards[side]["details"] = None
        assert any("no protected" in message for message in qs.reconcile(*boards))
    current = copy.deepcopy(snapshot)
    current["details"]["handwritten_files_outside_mypy"] = [paths[0]]
    assert any("already protected" in message for message in qs.reconcile(snapshot, snapshot, current))
    current["details"]["handwritten_files_outside_mypy"] = []
    current["metrics"]["handwritten_files"]["value"] = current["metrics"]["mypy_handwritten_files"]["value"] + 1
    assert any("checked library paths" in message for message in qs.reconcile(snapshot, snapshot, current))


def test_measured_paths_distinguish_legacy_information_from_protected_limits():
    from copy import deepcopy

    baseline = json.loads((Path(qs.__file__).parents[1] / "baseline/scoreboard-devel.json").read_bytes())
    current = deepcopy(baseline)
    current["kind"] = "measurement"
    paths = current["details"]["mypy_targets"]
    library = [p for p in paths if p.startswith("sportsdataverse/")]
    current["details"].update(handwritten_paths=library, handwritten_files_outside_mypy=[])
    current["metrics"]["handwritten_files"]["value"] = len(library)
    current["metrics"]["mypy_handwritten_files"]["value"] = len(library)
    assert not qs._measurement_errors(current)
    assert not qs.reconcile(baseline, baseline, current)
    for name in ("handwritten_paths", "handwritten_files_outside_mypy", "mypy_targets"):
        corrupted = deepcopy(current)
        del corrupted["details"][name]
        assert qs.compare(baseline, corrupted)
        assert qs.compare(corrupted, current)
        assert qs.compare(baseline, current, corrupted)
        assert qs.reconcile(corrupted, baseline, current)
    corrupted = deepcopy(current)
    corrupted["details"]["handwritten_paths"].append(library[0])
    assert qs.compare(baseline, corrupted)
    del corrupted["kind"]
    assert qs.compare(baseline, corrupted)
    current["details"]["handwritten_files_outside_mypy"] = [library[0]]
    assert qs.compare(baseline, current)
    current["details"]["handwritten_files_outside_mypy"] = []
    current["metrics"]["handwritten_files"]["value"] += 1
    assert qs.compare(baseline, current)


@pytest.mark.parametrize("already_present", [True, False])
def test_projected_measurement_tracks_both_sides_of_an_addition(already_present):
    root = Path(qs.__file__).parents[1]
    measured = json.loads((root / "baseline/scoreboard-devel.json").read_bytes())
    measured["kind"] = "measurement"
    targets = qs.mypy_targets(root)
    library = set(qs.handwritten_files(root))
    new = sorted(library.intersection(targets))[-1]
    previous = library if already_present else library - {new}
    measured["details"].update(
        mypy_targets=sorted(set(targets) - {new}),
        handwritten_paths=sorted(previous),
        handwritten_files_outside_mypy=sorted(previous - (set(targets) - {new})),
    )
    metrics = measured["metrics"]
    metrics["handwritten_files"]["value"] = len(previous)
    metrics["mypy_checked_files"]["value"] = len(targets) - 1
    metrics["mypy_handwritten_files"]["value"] = len(library.intersection(targets)) - 1
    assert not qs._measurement_errors(measured)

    result = qs.projected_scoreboard(root, json.dumps(measured), targets, library)
    projected = json.loads(result)
    assert not qs.compare(measured, projected)
    assert not qs.reconcile(measured, projected, projected)
    assert projected["details"]["handwritten_paths"] == sorted(library)
    assert projected["details"]["handwritten_files_outside_mypy"] == sorted(library - set(targets))
    assert projected["metrics"]["functions_over_100_lines"] == metrics["functions_over_100_lines"]
    assert qs.projected_scoreboard(root, result, targets, library) == result
