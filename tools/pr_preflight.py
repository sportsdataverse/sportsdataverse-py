"""Run the checks a pull request gets, before pushing it, and report every failure.

The steps come from the workflow files themselves (``JOBS``), so a check added to
CI is run here too. They run on the merge of your last commit into the base, as
GitHub does, in a temporary worktree: your checkout is not touched, and a clash
with something merged since you branched shows up. A failing step does not stop
the ones after it.

    uv run python tools/pr_preflight.py               # everything below, about as long as CI
    uv run python tools/pr_preflight.py --quick       # leave out the slow test suites
    uv run python tools/pr_preflight.py --only mypy   # steps whose name contains the text
    uv run python tools/pr_preflight.py --list

What it cannot cover is in ``CI_ONLY``. ``tests/tools/test_pr_preflight.py`` fails
when a workflow gains a pull request job that is in neither table.
"""

from __future__ import annotations

import argparse
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import NamedTuple

import yaml

ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS = ".github/workflows"

JOBS = {
    "quality.yml": ("lint-typecheck",),
    "codegen.yml": ("drift-check", "codegen-tests"),
}
CI_ONLY = {
    "codegen.yml/release-audit": "informational, reads the live release list",
    "conda-build.yml/build": "needs conda, and only runs when the recipe changes",
    "data-diff.yml/data-diff": "posts a report on the pull request, never a failure",
    "docs-index.yml/build": "builds the docs search index",
    "quality.yml/ncaa-windows": "needs Windows",
    "tests.yml/floor-import": "needs its own Python 3.10 environment",
    "wheel-check.yml/installed": "builds and installs the wheel in clean environments",
}
# Minutes each: the mutation rows a change touches, the replay suites and the codegen suite.
SLOW = ("mutation rows", "regressions", "Codegen test suite")
SETUP = ("uv python install", "uv sync")
TAIL = 25
# Where the scoreboard steps keep the base's files, seen from the worktree. Relative, because
# the commands don't quote it and a temporary folder's full path may hold a space.
BASELINE = "../baseline"

# The values GitHub gives these on a pull request into the base. An expression that is not
# listed stops the run: a wrong value could make a check pass without checking anything.
EXPRESSIONS = {
    "github.base_ref": "{base_name}",
    "github.event.merge_group.base_sha || 'HEAD^1'": "HEAD^1",
    "github.event.merge_group.base_ref": "",
    "github.event.merge_group.base_sha": "",
}


class Step(NamedTuple):
    job: str
    name: str
    run: str
    env: dict[str, str]


class Result(NamedTuple):
    step: Step
    passed: bool
    seconds: float
    output: str


def on_pull_request(condition: str | None) -> bool:
    """Whether a job's or step's ``if:`` lets it run on a pull request."""
    condition = condition or ""
    if "github.event_name" not in condition:
        return "refs/heads/main" not in condition
    return "github.event_name == 'pull_request'" in condition


def expand(value: str, base_name: str) -> str:
    """Fill a workflow ``${{ }}`` expression with its pull request value."""

    def fill(match: re.Match[str]) -> str:
        expression = match[1].strip()
        if expression not in EXPRESSIONS:
            raise SystemExit(
                f"pr_preflight does not know the workflow expression {expression!r}: add it to EXPRESSIONS"
            )
        return EXPRESSIONS[expression].format(base_name=base_name)

    return re.sub(r"\$\{\{(.*?)\}\}", fill, value)


def load_steps(root: Path, base_name: str) -> list[Step]:
    """Every ``run:`` step of ``JOBS`` that a pull request runs, in CI's order."""
    steps = []
    for workflow, jobs in JOBS.items():
        spec = yaml.safe_load((root / WORKFLOWS / workflow).read_text(encoding="utf-8"))
        for job in jobs:
            for raw in spec["jobs"][job]["steps"]:
                run = raw.get("run", "")
                if raw.get("id") == "verify-merge-inputs":
                    # No event file locally. Check the actual merge against the two requested commits.
                    run = 'test "$(git show -s --format=%P HEAD)" = "$PREFLIGHT_BASE $PREFLIGHT_HEAD"'
                if run.startswith("uv sync") and "--locked" in run:
                    run = "uv lock --check"  # what --locked adds; the environment stays as it is
                if not run or run.startswith(SETUP) or not on_pull_request(raw.get("if")):
                    continue
                env = {key: expand(str(value), base_name) for key, value in raw.get("env", {}).items()}
                steps.append(Step(job, raw["name"], expand(run, base_name), env))
    return steps


def choose(steps: list[Step], only: list[str], quick: bool) -> list[Step]:
    """Narrow the steps. The ones that write files or variables for a later step always stay."""
    if only:
        wanted = [text.lower() for text in only]
        steps = [
            s
            for s in steps
            if "SCOREBOARD_DIR" in s.run or "GITHUB_ENV" in s.run or any(text in s.name.lower() for text in wanted)
        ]
    if quick:
        steps = [s for s in steps if not any(text in s.name for text in SLOW)]
    return steps


def find_bash() -> str:
    """Git for Windows' bash where there is one: the ``bash`` on a Windows PATH may be WSL's."""
    git_path = shutil.which("git") if os.name == "nt" else None
    beside_git = [parent / "bin" / "bash.exe" for parent in Path(git_path).parents] if git_path else []
    bash = next((str(path) for path in beside_git if path.is_file()), None) or shutil.which("bash")
    if not bash:
        raise SystemExit("pr_preflight needs bash")
    return bash


def run_step(step: Step, tree: Path, env: dict[str, str]) -> Result:
    """Run one step the way GitHub does, and keep what it exports for the next ones."""
    exported = Path(env["GITHUB_ENV"])
    exported.write_text("", encoding="utf-8")
    script = step.run.replace("/tmp/baseline", BASELINE)
    started = time.monotonic()
    done = subprocess.run(
        [find_bash(), "--noprofile", "--norc", "-eo", "pipefail", "-c", script],
        cwd=tree,
        env=env | step.env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    for line in exported.read_text(encoding="utf-8").splitlines():
        key, _, value = line.partition("=")
        env[key] = value
    return Result(step, done.returncode == 0, time.monotonic() - started, done.stdout)


def _checkout_env() -> dict[str, str]:
    """Resolve the checkout from the subprocess directory, including when invoked by a Git hook."""
    local = {"GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_PREFIX"}
    return {k: v for k, v in os.environ.items() if k not in local}


def git(*args: str, cwd: Path | None = None) -> str:
    return subprocess.run(
        ["git", *args], cwd=cwd or ROOT, env=_checkout_env(), check=True, capture_output=True, text=True
    ).stdout.strip()


def merge_into_base(base: str, tree: Path) -> None:
    """Check out the merge GitHub would test: first parent the base, second parent this commit."""
    head = git("rev-parse", "HEAD")
    git("worktree", "add", "--detach", str(tree), base)
    who = ["-c", "user.name=preflight", "-c", "user.email=preflight@localhost", "-c", "commit.gpgsign=false"]
    merge = subprocess.run(
        ["git", *who, "merge", "--no-ff", "--no-edit", "--no-verify", head],
        cwd=tree,
        env=_checkout_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    if merge.returncode:
        raise SystemExit(f"{head[:9]} does not merge into {base}:\n{merge.stdout}{merge.stderr}")
    if git("rev-parse", "HEAD", cwd=tree) == git("rev-parse", f"{base}^{{commit}}"):
        raise SystemExit(f"nothing to check: {head[:9]} is already in {base}")


def show(result: Result) -> None:
    """Print how a step ended as soon as it does, with the end of its output if it failed."""
    if result.passed:
        print(f"pass  {result.step.name}", flush=True)
        return
    tail = "\n".join(result.output.rstrip().splitlines()[-TAIL:])
    print(f"\nFAIL  {result.step.name}\n{tail}\n", flush=True)


def report(results: list[Result]) -> int:
    """Print one line per step. Returns the exit code."""
    failed = [r for r in results if not r.passed]
    print()
    for result in results:
        print(f"{'pass' if result.passed else 'FAIL'}  {result.seconds:6.0f}s  {result.step.job}: {result.step.name}")
    print(f"\n{len(results) - len(failed)} of {len(results)} steps passed.")
    return 1 if failed else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--base", default="origin/main", help="what the pull request goes into (default: origin/main)")
    parser.add_argument("--only", action="append", default=[], metavar="TEXT", help="only steps named like this")
    parser.add_argument("--quick", action="store_true", help="leave out the slow test suites")
    parser.add_argument("--list", action="store_true", help="print the steps and stop")
    args = parser.parse_args(argv)

    base_name = args.base.removeprefix("origin/")
    if args.list:
        for step in choose(load_steps(ROOT, base_name), args.only, args.quick):
            print(f"{step.job}: {step.name}")
        for job, why in CI_ONLY.items():
            print(f"CI only  {job}: {why}")
        return 0

    if git("status", "--porcelain", "--untracked-files=no"):
        print("Uncommitted changes are not checked: this tests your last commit.", flush=True)
    if args.base.startswith("origin/"):
        git("fetch", "--quiet", "origin", base_name)
    print(f"Testing the merge into {args.base} at {git('rev-parse', '--short', args.base).strip()}", flush=True)

    with tempfile.TemporaryDirectory(prefix="pr-preflight-") as folder:
        scratch = Path(folder)
        tree = scratch / "tree"
        env = _checkout_env() | {
            "GITHUB_EVENT_NAME": "pull_request",
            "PREFLIGHT_BASE": git("rev-parse", f"{args.base}^{{commit}}"),
            "PREFLIGHT_HEAD": git("rev-parse", "HEAD"),
            "GITHUB_ENV": str(scratch / "env"),
            "GITHUB_OUTPUT": str(scratch / "output"),
            "GITHUB_STEP_SUMMARY": os.devnull,
            "GITHUB_WORKSPACE": tree.as_posix(),
            "SCOREBOARD_DIR": BASELINE,
            # This checkout's environment, importing the merged tree's code.
            "UV_PROJECT_ENVIRONMENT": sys.prefix,
            "UV_NO_SYNC": "1",
            "PYTHONPATH": str(tree),
        }
        try:
            merge_into_base(args.base, tree)
            if (tree / "uv.lock").read_bytes() != (ROOT / "uv.lock").read_bytes():
                print(
                    "The base has a different uv.lock: merge it and run `uv sync` for CI's exact versions.", flush=True
                )
            results = []
            for step in choose(load_steps(tree, base_name), args.only, args.quick):
                results.append(run_step(step, tree, env))
                show(results[-1])
        finally:
            subprocess.run(
                ["git", "worktree", "remove", "--force", str(tree)],
                cwd=ROOT,
                env=_checkout_env(),
                check=False,
                capture_output=True,
            )
    return report(results)


if __name__ == "__main__":
    raise SystemExit(main())
