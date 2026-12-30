"""tools/pr_preflight.py: the local run covers what a pull request runs, and one failure hides nothing."""

from __future__ import annotations

import shlex
import subprocess

import pytest
import yaml

from tools import pr_preflight as preflight

WORKFLOWS = preflight.ROOT / preflight.WORKFLOWS


def _specs() -> dict[str, dict]:
    return {path.name: yaml.safe_load(path.read_text(encoding="utf-8")) for path in sorted(WORKFLOWS.glob("*.yml"))}


def _triggers(spec: dict) -> dict:
    return spec.get("on", spec.get(True))  # YAML 1.1 reads a bare `on` as True


def test_every_pull_request_job_is_run_or_named_as_ci_only():
    jobs = {
        f"{name}/{job}"
        for name, spec in _specs().items()
        if "pull_request" in _triggers(spec)
        for job, body in spec["jobs"].items()
        if preflight.on_pull_request(body.get("if"))
    }
    here = {f"{name}/{job}" for name, names in preflight.JOBS.items() for job in names}
    assert jobs == here | set(preflight.CI_ONLY)
    assert not here & set(preflight.CI_ONLY)


def test_the_steps_that_turned_main_red_are_all_there():
    """#1958 and #1960 skipped the scoreboard and the mutation dry-run, and both failed after the merge."""
    commands = "\n".join(step.run for step in preflight.load_steps(preflight.ROOT, "main"))
    for command in (
        "uv lock --check",
        "test_mypy_inventory.py",
        "quality_scoreboard.py --check",
        "run_guards.py",
        "run_mutants.py --dry-run",
        "ruff check --no-fix",
        "ruff format --check",
        "uv run --frozen mypy",
        "uv run --frozen python -m mypy sportsdataverse/raw_source.py",
        "pytest tests/contracts/",
        "generate.py --check",
        "pytest tests/codegen/",
    ):
        assert command in commands
    assert "uv sync" not in commands and "${{" not in commands


def test_quality_lint_and_format_are_standalone_read_only_steps():
    steps = preflight.load_steps(preflight.ROOT, "main")
    commands = [shlex.split(step.run) for step in steps if step.name in {"ruff lint", "ruff format check"}]
    assert commands == [
        ["uv", "run", "--frozen", "ruff", "check", "--no-fix", "sportsdataverse/", "tests/", "tools/"],
        ["uv", "run", "--frozen", "ruff", "format", "--check", "sportsdataverse/", "tests/", "tools/"],
    ]


def test_local_merge_check_uses_the_requested_commits_without_a_github_event():
    (step,) = [s for s in preflight.load_steps(preflight.ROOT, "main") if "Verify the proposed merge" in s.name]
    assert "%P" in step.run and "$PREFLIGHT_BASE $PREFLIGHT_HEAD" in step.run
    assert "--ci-base" not in step.run


def test_a_failed_check_does_not_skip_the_ones_after_it_in_ci():
    """The lint job used to stop at its first failure, so each push showed one problem."""
    steps = _specs()["quality.yml"]["jobs"]["lint-typecheck"]["steps"]
    assert [step["name"] for step in steps[2:] if "!cancelled()" not in step.get("if", "")] == []


@pytest.mark.parametrize(
    ("condition", "runs"),
    [
        (None, True),
        ("${{ !cancelled() && steps.sync.outcome == 'success' }}", True),
        ("${{ github.event_name == 'pull_request' || github.event_name == 'merge_group' }}", True),
        ("${{ github.event_name != 'pull_request' && github.event_name != 'merge_group' }}", False),
        ("${{ github.event_name == 'schedule' || github.event_name == 'workflow_dispatch' }}", False),
        ("${{ needs.coverage.result != 'skipped' && github.ref == 'refs/heads/main' }}", False),
    ],
)
def test_on_pull_request(condition, runs):
    assert preflight.on_pull_request(condition) is runs


def test_an_unknown_expression_stops_the_run():
    assert preflight.expand("${{ github.base_ref }}", "devel-x") == "devel-x"
    with pytest.raises(SystemExit, match="github.actor"):
        preflight.expand("${{ github.actor }}", "main")


def test_only_and_quick():
    steps = preflight.load_steps(preflight.ROOT, "main")
    names = [step.name for step in preflight.choose(steps, ["scoreboard (no metric"], quick=False)]
    assert [name for name in names if name.startswith("Read the scoreboard")]  # it writes the file the gate reads
    names = [step.name for step in preflight.choose(steps, ["validation harness"], quick=False)]
    # without the variable this one exports, a contract test skips here and runs in CI
    assert names[-2:] == ["Enable root binding diagnostics on public API changes", "validation harness contract tests"]
    assert len(names) == 3
    quick = preflight.choose(steps, [], quick=True)
    assert 0 < len(quick) < len(steps)
    assert not [
        step.name for step in quick if "run_mutants.py --changed-since" in step.run or "tests/codegen/ " in step.run
    ]


def _git(cwd, *args):
    who = ["-c", "user.name=t", "-c", "user.email=t@x", "-c", "commit.gpgsign=false"]
    return subprocess.run(["git", *who, *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


@pytest.fixture
def repo(tmp_path, monkeypatch):
    """A base with one commit the branch lacks, and a branch whose second check fails."""
    root = tmp_path / "repo"
    (root / preflight.WORKFLOWS).mkdir(parents=True)
    steps = [
        {"name": "Install", "run": "uv sync --frozen"},
        {"name": "exports", "run": 'echo "MARK=kept" >> "$GITHUB_ENV"'},
        {"name": "fails", "run": "echo the cause; false; echo never"},
        {
            "name": "sees both sides",
            "run": 'cat from_base from_branch; git diff --name-only HEAD^1; test "$MARK" = kept',
        },
        {"name": "main only", "if": "github.event_name == 'push'", "run": "exit 1"},
    ]
    workflow = {"on": {"pull_request": None}, "jobs": {"check": {"steps": steps}}}
    (root / preflight.WORKFLOWS / "ci.yml").write_text(yaml.safe_dump(workflow), encoding="utf-8")
    (root / "uv.lock").write_text("", encoding="utf-8")
    _git(root, "init", "-q", "-b", "main")
    _git(root, "add", ".")
    _git(root, "commit", "-qm", "start")
    _git(root, "checkout", "-qb", "topic")
    (root / "from_branch").write_text("branch\n", encoding="utf-8")
    _git(root, "add", ".")
    _git(root, "commit", "-qm", "branch")
    _git(root, "checkout", "-q", "main")
    (root / "from_base").write_text("base\n", encoding="utf-8")
    _git(root, "add", ".")
    _git(root, "commit", "-qm", "base")
    _git(root, "checkout", "-q", "topic")
    monkeypatch.setattr(preflight, "ROOT", root)
    monkeypatch.setattr(preflight, "JOBS", {"ci.yml": ("check",)})
    return root


def test_an_annotated_tag_uses_its_commit_as_the_merge_parent(repo, monkeypatch):
    _git(repo, "tag", "-a", "review-base", "-m", "review", "main")
    commit = _git(repo, "rev-parse", "main")
    assert commit != _git(repo, "rev-parse", "review-base")
    observed = []

    def record(step, tree, env):
        observed.append((env["PREFLIGHT_BASE"], _git(tree, "rev-parse", "HEAD^1")))
        return preflight.Result(step, True, 0, "")

    monkeypatch.setattr(preflight, "run_step", record)
    assert preflight.main(["--base", "review-base"]) == 0
    assert observed and set(observed) == {(commit, commit)}


def test_runs_the_merge_and_goes_on_after_a_failure(repo, capsys, monkeypatch):
    source = WORKFLOWS / "quality.yml"
    staged = repo / source.name
    staged.write_bytes(source.read_bytes())
    _git(repo, "add", source.name)
    staged.write_bytes((WORKFLOWS / "codegen.yml").read_bytes())
    untracked = repo / "baseline.json"
    untracked.write_bytes((WORKFLOWS.parents[1] / "baseline/scoreboard-devel.json").read_bytes())
    before = (_git(repo, "write-tree"), staged.read_bytes(), untracked.read_bytes())
    # A hook may export repository-local paths. They must not leak into the merge or its checks.
    monkeypatch.setenv("GIT_INDEX_FILE", str(repo / ".git/index"))
    monkeypatch.setenv("GIT_WORK_TREE", str(repo))
    monkeypatch.setenv("GIT_DIR", str(repo / ".git"))
    head = _git(repo, "rev-parse", "HEAD")
    assert preflight.main(["--base", "main"]) == 1
    out = capsys.readouterr().out
    assert "FAIL  fails\nthe cause" in out and "never" not in out
    assert "2 of 3 steps passed." in out
    assert before == (_git(repo, "write-tree"), staged.read_bytes(), untracked.read_bytes())
    assert _git(repo, "rev-parse", "HEAD") == head
    assert len(_git(repo, "worktree", "list").splitlines()) == 1


def test_a_temporary_folder_with_a_space_and_a_signer_that_is_missing(repo, tmp_path, monkeypatch, capsys):
    """Both used to fail the run for a reason that has nothing to do with the change."""
    steps = [
        {"name": "write", "run": 'mkdir -p "$SCOREBOARD_DIR"; echo kept > "$SCOREBOARD_DIR/gate.json"'},
        {"name": "read", "run": "cat /tmp/baseline/gate.json"},
    ]
    workflow = {"on": {"pull_request": None}, "jobs": {"check": {"steps": steps}}}
    (repo / preflight.WORKFLOWS / "ci.yml").write_text(yaml.safe_dump(workflow), encoding="utf-8")
    _git(repo, "commit", "-qam", "two steps")
    _git(repo, "config", "commit.gpgsign", "true")
    _git(repo, "config", "gpg.program", "no-such-signer")
    folder = tmp_path / "First Last"
    folder.mkdir()
    monkeypatch.setattr(preflight.tempfile, "tempdir", str(folder))
    assert preflight.main(["--base", "main"]) == 0
    assert "2 of 2 steps passed." in capsys.readouterr().out


def test_a_branch_that_does_not_merge_is_reported(repo):
    (repo / "from_base").write_text("clash\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "clash")
    with pytest.raises(SystemExit, match="does not merge into main"):
        preflight.main(["--base", "main"])
    assert len(_git(repo, "worktree", "list").splitlines()) == 1


def test_nothing_to_check(repo):
    _git(repo, "checkout", "-q", "main")
    with pytest.raises(SystemExit, match="already in main"):
        preflight.main(["--base", "main"])
