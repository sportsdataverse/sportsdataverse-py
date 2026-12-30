"""The mutation runner itself can fail: a killable row passes, a test that cannot fail fails the run."""

import importlib.util
import os
import py_compile
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

_spec = importlib.util.spec_from_file_location(
    "run_mutants", Path(__file__).resolve().parents[2] / "tools" / "run_mutants.py"
)
rm = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(rm)

SOURCE = "def add(a, b):\n    return a + b\n"
TESTS = (
    "from mod import add\n\n\n"
    "def test_add():\n    assert add(1, 2) == 3\n\n\n"
    "def test_always():\n    assert True\n\n\n"
    "def test_red():\n    assert add(1, 1) == 3\n"
)


def row(id_, test, expected="kill", snippet="return a + b", mutant="return a - b"):
    return {
        "id": id_,
        "finding": "T-1",
        "file": "mod.py",
        "snippet": snippet,
        "mutant": mutant,
        "test": test,
        "expected": expected,
    }


@pytest.fixture
def tree(tmp_path, monkeypatch):
    (tmp_path / "mod.py").write_bytes(SOURCE.encode("utf-8"))  # bytes: no CRLF translation on Windows
    (tmp_path / "test_mod.py").write_text(TESTS, encoding="utf-8")
    # pinned explicitly so these tests also run against an older runner that defaulted to `uv run`
    monkeypatch.setattr(rm, "PYTEST_CMD", [sys.executable, "-m", "pytest"])
    monkeypatch.setattr(rm, "LIBRARY_DIRS", ())  # compiling site-packages takes ~20 s; these tests need only the tree

    def run(rows, *extra):
        reg = tmp_path / "registry.yaml"
        reg.write_text(rows if isinstance(rows, str) else yaml.safe_dump(rows, sort_keys=False), encoding="utf-8")
        return rm.main(["--registry", str(reg), "--root", str(tmp_path), *extra])

    return tmp_path, run


def test_killable_row_is_killed_and_the_source_is_restored(tree, capsys):
    root, run = tree
    assert run([row("kill-me", "test_mod.py::test_add")]) == 0
    out = capsys.readouterr().out
    assert "KILLED" in out and "T-1: 1/1 mutants killed" in out and "-> OK" in out
    assert (root / "mod.py").read_bytes() == SOURCE.encode("utf-8")


@pytest.mark.parametrize("selector", ["test_mod.py::test_always", "test_mod.py -k always"])
def test_survival_diagnosis_never_substitutes_the_full_file_verdict(tree, capsys, selector):
    root, run = tree
    (root / "test_mod.py").write_text(TESTS.split("def test_red")[0], encoding="utf-8")
    assert run([row("narrow", selector)], "--diagnose-selectors") == 1
    out = capsys.readouterr().out
    assert "survives its filter but fails in test_mod.py" in out
    assert "FAIL narrow" in out and "0 killed, 1 survived" in out
    assert (root / "mod.py").read_bytes() == SOURCE.encode("utf-8")


def test_selector_diagnosis_requires_a_clean_full_baseline(tree, capsys):
    _, run = tree
    assert run([row("narrow", "test_mod.py -k always")], "--diagnose-selectors") == 1
    assert "full-file check inconclusive" in capsys.readouterr().out


def test_a_test_that_cannot_fail_fails_the_run(tree, capsys):
    root, run = tree
    assert run([row("cannot-fail", "test_mod.py::test_always")]) == 1
    out = capsys.readouterr().out
    assert "SURVIVED" in out and "[FAIL]" in out and "FAIL cannot-fail" in out
    assert (root / "mod.py").read_bytes() == SOURCE.encode("utf-8")


def test_survive_until_rows_are_reported_never_fatal(tree, capsys):
    _, run = tree
    rows = [
        row("documented-gap", "test_mod.py::test_always", expected={"survive_until": "9.9"}),
        row("fixed-early", "test_mod.py::test_add", expected={"survive_until": "9.9"}),
    ]
    assert run(rows) == 0
    out = capsys.readouterr().out
    assert "[expected (until 9.9)]" in out and "[killed early]" in out and "0 unexpected -> OK" in out


def test_an_orphaned_survive_until_row_is_fatal(tree, capsys):
    """A refactor that moves the snippet must not leave a documented gap silently green (R1)."""
    _, run = tree
    rows = [
        row("drifted", "test_mod.py::test_always", expected={"survive_until": "9.9"}, snippet="return a * b"),
        row("test-gone", "gone_test.py::test_x", expected={"survive_until": "9.9"}),
    ]
    assert run(rows) == 1
    out = capsys.readouterr().out
    assert "snippet occurs 0 times" in out and "test not found: gone_test.py" in out
    assert "2 errors, 2 unexpected -> FAIL drifted, test-gone" in out


def test_a_kill_row_needs_a_green_baseline_and_a_compiling_mutant(tree, capsys):
    """A red-before-the-mutant test or a SyntaxError mutant is an error, never a kill (R2)."""
    _, run = tree
    assert run([row("already-red", "test_mod.py::test_red")]) == 1
    assert "test is not green without the mutant" in capsys.readouterr().out
    assert run([row("syntax", "test_mod.py::test_add", mutant="return a +")]) == 1
    assert "mutant does not compile" in capsys.readouterr().out


def test_only_selects_by_id_finding_or_group(tree, capsys):
    _, run = tree
    rows = [row("a", "test_mod.py::test_add"), {**row("b", "test_mod.py::test_always"), "group": "g"}]
    assert run(rows, "--only", "a") == 0
    assert "REGISTRY: 1 rows" in capsys.readouterr().out
    assert run(rows, "--only", "g") == 1
    assert "g: 0/1 mutants killed" in capsys.readouterr().out
    with pytest.raises(SystemExit, match="no row has that id"):
        run(rows, "--only", "nope")


def test_dry_run_rejects_an_unmatched_snippet_and_a_line_keyed_row(tree, capsys):
    _, run = tree
    assert run([row("stale", "test_mod.py::test_add", snippet="return a * b")], "--dry-run") == 1
    assert "snippet occurs 0 times" in capsys.readouterr().out
    assert run([row("ok", "test_mod.py::test_add")], "--dry-run") == 0
    assert "DRY-RUN: 1/1 rows applicable" in capsys.readouterr().out
    with pytest.raises(SystemExit, match="keyed on line"):
        run([{**row("by-line", "test_mod.py::test_add"), "line": 2}], "--list")


def test_registry_rejects_identity_mutants_duplicate_ids_and_duplicate_keys(tree):
    _, run = tree
    with pytest.raises(SystemExit, match="mutant equals snippet"):
        run([row("same", "test_mod.py::test_add", mutant="return a + b")], "--list")
    with pytest.raises(SystemExit, match="duplicate id"):
        run([row("twice", "test_mod.py::test_add"), row("twice", "test_mod.py::test_always")], "--list")
    twice_expected = yaml.safe_dump([row("k", "test_mod.py::test_add")], sort_keys=False)
    twice_expected += "  expected:\n    survive_until: '9.9'\n"
    with pytest.raises(yaml.constructor.ConstructorError, match="duplicate key"):
        run(twice_expected, "--list")


@pytest.mark.parametrize("cache_min_rows", [1, 99], ids=["shared-cache", "empty-cache"])
def test_a_same_length_mutant_written_in_the_same_second_is_still_killed(tree, capsys, monkeypatch, cache_min_rows):
    """The green baseline must not leave bytecode the mutated run then imports (re-review F1).

    A ``.pyc`` is keyed on the source's integer-second mtime and its size; `return a - b` is as long
    as `return a + b`. Pinning the source mtime before every pytest run makes "both writes in the
    same second" deterministic instead of a timing coin flip. The shared cache holds bytecode of the
    original before the mutant is written, so it must be checked against the source's bytes, not its mtime.
    """
    root, run = tree
    real = rm._pytest
    pinned = 1_700_000_000
    monkeypatch.setattr(rm, "CACHE_MIN_ROWS", cache_min_rows)
    os.utime(root / "mod.py", (pinned, pinned))  # the mtime the cache is built at, too

    def same_second(row_, root_, pycache):
        os.utime(root_ / row_["file"], (pinned, pinned))
        return real(row_, root_, pycache)

    monkeypatch.setattr(rm, "_pytest", same_second)
    assert run([row("same-second", "test_mod.py::test_add")]) == 0
    assert "KILLED" in capsys.readouterr().out
    assert not (root / "__pycache__").exists()  # the runner wrote no bytecode next to the source


def test_the_shared_cache_is_built_once_and_holds_checked_hash_bytecode(tree, capsys, monkeypatch):
    """Every pytest run compiled polars, pandas and the package again until 2026-12-22 (~12 s a run, two a row)."""
    root, run = tree
    rows = [row(f"r{i}", "test_mod.py::test_add") for i in range(rm.CACHE_MIN_ROWS)]
    real, seen = rm._pytest, []

    def spy(row_, root_, pycache):
        pycs = list(pycache.rglob("mod.*.pyc"))
        seen.append((pycache, [int.from_bytes(p.read_bytes()[4:8], "little") for p in pycs]))
        return real(row_, root_, pycache)

    monkeypatch.setattr(rm, "_pytest", spy)
    assert run(rows) == 0
    assert capsys.readouterr().out.count("bytecode cache built") == 1
    assert len(seen) == 2 * len(rows) and len({cache for cache, _ in seen}) == 1
    assert all(flags == [0b11] for _, flags in seen)  # PEP 552: hash-based, checked against the source
    assert not seen[0][0].exists() and not (root / "__pycache__").exists()


def test_a_stale_pyc_from_an_earlier_run_is_never_imported(tree, capsys):
    """PYTHONDONTWRITEBYTECODE alone is not enough: an existing pyc must be ignored too (re-review F1)."""
    root, run = tree
    src = root / "mod.py"
    pyc = root / "__pycache__" / f"mod.{sys.implementation.cache_tag}.pyc"
    # an unchecked-hash pyc of the ORIGINAL source: CPython imports it without looking at the source
    py_compile.compile(str(src), cfile=str(pyc), invalidation_mode=py_compile.PycInvalidationMode.UNCHECKED_HASH)
    assert run([row("stale-pyc", "test_mod.py::test_add")]) == 0
    assert "KILLED" in capsys.readouterr().out


def test_a_test_that_selects_nothing_is_an_error_not_a_survivor(tree, capsys):
    """A survive_until row whose `-k` stops matching must not stay green (re-review F2)."""
    _, run = tree
    rows = [row("nothing-selected", 'test_mod.py -k "no_such_test"', expected={"survive_until": "9.9"})]
    assert run(rows) == 1
    out = capsys.readouterr().out
    assert "no tests collected (pytest rc 5)" in out and "FAIL nothing-selected" in out


def test_utf8_output_from_the_child_pytest_is_classified_not_crashed_on(tree, capsys, monkeypatch):
    """The child pytest's UTF-8 output must not crash the runner under a cp1252 Windows locale.

    Decoded with the locale codec, the reader thread raised, `proc.stdout` came back None and the runner
    died before classifying the row. "\u00c1" (UTF-8 C3 81) is the trigger: 0x81 is one of the five bytes
    cp1252 leaves undefined, while "\u2713" and "\u00e9" only decode to mojibake.
    """
    root, run = tree
    (root / "test_utf8.py").write_text(
        'from mod import add\n\n\ndef test_add_utf8():\n    assert add(1, 2) == 3, "\u00c1 \u2713"\n',
        encoding="utf-8",
    )
    monkeypatch.setenv("PYTHONIOENCODING", "utf-8")  # the child writes UTF-8 whatever the platform locale
    assert run([row("utf8-output", "test_utf8.py::test_add_utf8")]) == 0
    out = capsys.readouterr().out
    assert "KILLED" in out and "T-1: 1/1 mutants killed" in out and "-> OK" in out
    assert (root / "mod.py").read_bytes() == SOURCE.encode("utf-8")


@pytest.mark.parametrize("n", [1, 2, 3, 4, 5, 6, 7, 8])
def test_shards_partition_the_real_registry_exactly(n):
    """CI runs `--shard i/N` per matrix job: every row must land in exactly one shard, none dropped."""
    rows = rm.load_registry(rm.REGISTRY)
    ids = [r["id"] for r in rows]
    shards = [[r["id"] for r in rm.shard(rows, f"{i}/{n}")] for i in range(1, n + 1)]
    flat = [x for s in shards for x in s]
    assert sorted(flat) == sorted(ids) and len(flat) == len(ids)
    assert max(map(len, shards)) - min(map(len, shards)) <= 1
    assert rm.shard(rows, None) == rows


@pytest.mark.parametrize("spec", ["0/4", "5/4", "1", "a/b", "1/0"])
def test_a_bad_shard_spec_is_rejected(spec):
    with pytest.raises(SystemExit, match="--shard"):
        rm.shard([{"id": "x"}], spec)


def test_shard_runs_only_its_slice(tree, capsys):
    _, run = tree
    rows = [row(f"r{i}", "test_mod.py::test_add") for i in range(3)]
    assert run(rows, "--shard", "2/2", "--list") == 0
    out = capsys.readouterr().out
    assert "REGISTRY: 1 rows" in out and "shard 2/2" in out and " r1 " in out and " r0 " not in out


def test_a_shard_that_selects_no_rows_fails():
    """A matrix wider than the registry must not yield a green job that ran nothing."""
    with pytest.raises(SystemExit, match="selects no rows"):
        rm.shard([{"id": "a"}, {"id": "b"}], "3/3")


def test_paths_selects_rows_by_source_or_test_file_and_the_registry_selects_all(tree, capsys):
    _, run = tree
    rows = [row("src", "test_mod.py::test_add"), {**row("other", "other_test.py::test_x"), "file": "other.py"}]
    assert run(rows, "--list", "--paths", "mod.py") == 0
    out = capsys.readouterr().out
    assert "REGISTRY: 1 rows" in out and " src " in out and " other " not in out
    assert run(rows, "--list", "--paths", "other_test.py") == 0
    out = capsys.readouterr().out
    assert "REGISTRY: 1 rows" in out and " other " in out
    assert run(rows, "--list", "--paths", "registry.yaml") == 0  # an edited registry re-checks every row
    assert "REGISTRY: 2 rows" in capsys.readouterr().out


def test_paths_that_touch_no_row_pass_and_say_so(tree, capsys):
    _, run = tree
    stale = row("stale", "test_mod.py::test_add", snippet="return a * b")
    assert run([stale], "--dry-run", "--paths", "README.md") == 0
    assert "no row touches the 1 changed path(s)" in capsys.readouterr().out
    assert run([stale], "--dry-run", "--paths", "mod.py") == 1  # the touched stale row is still caught
    assert "snippet occurs 0 times" in capsys.readouterr().out


# Independent of the developer's git config: no signing, no commit hooks, no inherited GIT_DIR/GIT_INDEX_FILE.
GIT = ["git", "-c", "user.email=t@t", "-c", "user.name=t", "-c", "commit.gpgsign=false"]
_GIT_ENV = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}


def _git(root, *args):
    subprocess.run([*GIT, *args], cwd=root, check=True, env=_GIT_ENV)


def _commit(root, msg):
    if not (root / ".git").exists():
        _git(root, "init", "-q")
    _git(root, "add", "-A")
    _git(root, "commit", "-q", "--no-verify", "-m", msg)


def _main(root, *extra):
    return rm.main(["--registry", str(root / "registry.yaml"), "--root", str(root), *extra])


def test_changed_since_selects_the_rows_a_diff_touches(tree, capsys):
    root, _ = tree
    rows = [row("src", "test_mod.py::test_add"), {**row("other", "other_test.py::test_x"), "file": "other.py"}]
    (root / "registry.yaml").write_text(yaml.safe_dump(rows, sort_keys=False), encoding="utf-8")
    _commit(root, "base")
    (root / "mod.py").write_bytes(SOURCE.encode("utf-8") + b"# edited\n")
    assert _main(root, "--list", "--changed-since", "HEAD") == 0  # uncommitted: not a diff between commits
    assert "no row touches the 0 changed path(s)" in capsys.readouterr().out
    _commit(root, "edit mod")
    assert _main(root, "--list", "--changed-since", "HEAD~1") == 0
    out = capsys.readouterr().out
    assert "REGISTRY: 1 rows" in out and " src " in out and " other " not in out
    with pytest.raises(SystemExit, match="git merge-base failed"):
        _main(root, "--list", "--changed-since", "no-such-ref")


def test_changed_since_runs_only_the_edited_registry_rows_not_all_of_them(tree, capsys):
    """An edited registry must not select every row in CI (1,300 rows at ~22 s each)."""
    root, _ = tree
    rows = [row(f"r{i}", "test_mod.py::test_add") for i in range(3)]
    (root / "registry.yaml").write_text(yaml.safe_dump(rows, sort_keys=False), encoding="utf-8")
    _commit(root, "base")
    edited = [rows[0], {**rows[1], "mutant": "return a * b"}, rows[2], row("new", "test_mod.py::test_add")]
    (root / "registry.yaml").write_text(yaml.safe_dump(edited, sort_keys=False), encoding="utf-8")
    _commit(root, "edit registry")
    assert _main(root, "--list", "--changed-since", "HEAD~1") == 0
    out = capsys.readouterr().out
    assert "REGISTRY: 2 rows" in out and " r1 " in out and " new " in out and " r0 " not in out


def test_max_rows_caps_the_selection_and_says_so(tree, capsys):
    _, run = tree
    rows = [row(f"r{i}", "test_mod.py::test_add") for i in range(5)]
    assert run(rows, "--list", "--paths", "mod.py", "--max-rows", "2") == 0
    out = capsys.readouterr().out
    assert "5 rows selected; running the first 2" in out and "REGISTRY: 2 rows" in out


def test_changed_since_ignores_what_the_ref_gained_after_the_branch_point(tree, capsys):
    """`--changed-since origin/main` on a branch must not pick up rows main's newer commits touched."""
    root, _ = tree
    rows = [row("src", "test_mod.py::test_add"), {**row("other", "other_test.py::test_x"), "file": "other.py"}]
    (root / "registry.yaml").write_text(yaml.safe_dump(rows, sort_keys=False), encoding="utf-8")
    _commit(root, "base")
    _git(root, "branch", "topic")
    (root / "other.py").write_text("x = 1\n", encoding="utf-8")
    _commit(root, "main moves on")
    _git(root, "checkout", "-q", "topic")
    (root / "mod.py").write_bytes(SOURCE.encode("utf-8") + b"# topic edit\n")
    _commit(root, "topic edit")
    base = _base_branch(root)
    assert _main(root, "--list", "--changed-since", base) == 0
    out = capsys.readouterr().out
    assert "REGISTRY: 1 rows" in out and " src " in out and " other " not in out


def _base_branch(root):
    names = subprocess.run(
        ["git", "for-each-ref", "--format=%(refname:short)", "refs/heads/"],
        cwd=root,
        capture_output=True,
        text=True,
        env=_GIT_ENV,
    ).stdout.split()
    return next(b for b in names if b != "topic")  # whatever init.defaultBranch named it


def test_changed_since_compares_the_registry_at_the_branch_point_not_the_ref_tip(tree, capsys):
    """A registry row the base branch edited after the branch point is not this branch's change."""
    root, _ = tree
    rows = [row(f"r{i}", "test_mod.py::test_add") for i in range(3)]
    (root / "registry.yaml").write_text(yaml.safe_dump(rows, sort_keys=False), encoding="utf-8")
    _commit(root, "base")
    _git(root, "branch", "topic")
    on_main = [{**rows[0], "mutant": "return a * b"}, rows[1], rows[2]]
    (root / "registry.yaml").write_text(yaml.safe_dump(on_main, sort_keys=False), encoding="utf-8")
    _commit(root, "main edits r0")
    _git(root, "checkout", "-q", "topic")
    on_topic = [rows[0], {**rows[1], "mutant": "return b - a"}, rows[2]]
    (root / "registry.yaml").write_text(yaml.safe_dump(on_topic, sort_keys=False), encoding="utf-8")
    _commit(root, "topic edits r1")
    assert _main(root, "--list", "--changed-since", _base_branch(root)) == 0
    out = capsys.readouterr().out
    assert "REGISTRY: 1 rows" in out and " r1 " in out and " r0 " not in out


def test_paths_match_registry_paths_written_with_a_leading_dot_slash(tree, capsys):
    _, run = tree
    rows = [{**row("dotted", "./test_mod.py::test_add"), "file": "./mod.py"}]
    assert run(rows, "--list", "--paths", "mod.py") == 0
    assert "REGISTRY: 1 rows" in capsys.readouterr().out
    assert run(rows, "--list", "--paths", "test_mod.py") == 0
    assert "REGISTRY: 1 rows" in capsys.readouterr().out


def test_budget_runs_the_first_row_then_stops_and_says_so(tree, capsys):
    _, run = tree
    rows = [row(f"r{i}", "test_mod.py::test_add") for i in range(3)]
    assert run(rows, "--budget", "0") == 0
    out = capsys.readouterr().out
    assert out.count("KILLED") == 1 and "0s budget spent; 2 rows left for the nightly run" in out


@pytest.mark.parametrize("bad", ["0", "-1"])
def test_max_rows_below_one_is_rejected(tree, bad):
    _, run = tree
    with pytest.raises(SystemExit):
        run([row("a", "test_mod.py::test_add")], "--list", "--max-rows", bad)


def test_report_accounts_for_cap_timeout_and_invalid_sites(capsys):
    from tools.run_mutants import report_selection

    rows = [{"id": name} for name in ("k", "s", "i", "t", "late")]
    results = [
        (row, res, "")
        for row, res in zip(
            rows, [{"status": "killed"}, {"status": "survived"}, {"status": "error"}, {"status": "error", "rc": None}]
        )
    ]
    assert report_selection(rows, results) == {"killed": 1, "survived": 1, "invalid": 1, "timeout": 1, "untested": 1}
    out = capsys.readouterr().out
    assert "5 selected" in out and "(nightly registry): late" in out


def test_capped_order_interleaves_scoring_and_storage_without_losing_rows():
    rows = rm.load_registry(rm.REGISTRY)
    ordered = rm.prioritize(rows)
    assert sorted(r["id"] for r in ordered) == sorted(r["id"] for r in rows)
    assert "scor" in ordered[0]["id"] or ordered[0]["file"].endswith("/_scores.py")
    assert ordered[1]["file"].endswith(("/ncaa/pages.py", "/ncaa/capture.py"))
    assert rm.prioritize(ordered) == ordered


def test_all_skipped_is_an_error_but_a_partial_skip_can_kill(tree, capsys):
    root, run = tree
    module = root / "test_mod.py"
    module.write_text('import pytest\ndef test_skip():\n    pytest.skip("missing capture")\n', encoding="utf-8")
    assert run([row("empty", "test_mod.py")]) == 1
    output = capsys.readouterr().out
    assert "ERROR" in output and "all selected tests skipped" in output
    module.write_text(module.read_text(encoding="utf-8") + TESTS.split("def test_red")[0], encoding="utf-8")
    assert run([row("mixed", "test_mod.py")]) == 0
    assert "KILLED" in capsys.readouterr().out


@pytest.mark.parametrize("newline", ["\n", "\r\n"])
def test_multiline_timeout_mutation_changes_the_file_and_restores_original_bytes(tmp_path, monkeypatch, newline):
    rule = next(
        r
        for r in rm.load_registry(rm.ROOT / "tests/mutants/registry.yaml")
        if r["id"] == "cfb-ex34b-timeout-row-no-possession-change"
    )
    source = tmp_path / rule["file"]
    source.parent.mkdir(parents=True)
    text = (rm.ROOT / rule["file"]).read_text(encoding="utf-8")
    original = text.replace("\n", newline).encode("utf-8")
    source.write_bytes(original)
    test = tmp_path / rm.test_file_of(rule)
    test.parent.mkdir(parents=True)
    test.write_bytes((rm.ROOT / rm.test_file_of(rule)).read_bytes())
    observed = []

    def observe(*args):
        observed.append(source.read_text(encoding="utf-8"))
        return {"rc": 0 if rule["snippet"] in observed[-1] else 1, "tail": ""}

    monkeypatch.setattr(rm, "_pytest", observe)
    assert rm.run_row(rule, tmp_path)["status"] == "killed"
    assert observed == [text, text.replace(rule["snippet"], rule["mutant"], 1)]
    assert source.read_bytes() == original


def test_dry_run_leads_with_repairs_and_keeps_the_full_list_on_request(tree, capsys):
    _, run = tree
    rows = [
        row("working", "test_mod.py::test_add"),
        row("stale", "test_mod.py::test_add", snippet="return a * b"),
        row("lost-test", "gone_test.py"),
    ]
    assert run(rows, "--dry-run") == 1
    output = capsys.readouterr().out
    assert "working" not in output
    assert "stale  mod.py  ->  test_mod.py::test_add  !! snippet occurs 0 times" in output
    assert "lost-test  mod.py  ->  gone_test.py  !! test not found" in output
    assert "DRY-RUN: 1/3 rows applicable" in output
    assert run(rows, "--list", "--dry-run") == 1
    output = capsys.readouterr().out
    assert output.index("stale") < output.index("working")


def test_staged_real_mutation_target_does_not_select_rows(tmp_path):
    row = next(r for r in rm.load_registry(rm.REGISTRY) if r["file"].startswith("sportsdataverse/soccer/"))
    path = tmp_path / row["file"]
    path.parent.mkdir(parents=True)
    original = (rm.ROOT / row["file"]).read_text(encoding="utf-8")
    path.write_bytes(original.encode())
    _commit(tmp_path, "source")
    path.write_bytes(rm.mutate(original, row).encode())
    _git(tmp_path, "add", row["file"])
    assert not rm.touching([row], rm.changed_paths("HEAD", tmp_path))
    _commit(tmp_path, "mutation")
    assert rm.touching([row], rm.changed_paths("HEAD^", tmp_path)) == [row]
