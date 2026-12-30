"""Report both integration checks on the first-parent history of main.

Usage: gh auth login, then python tools/main_checks.py (from the checkout).
In CI the workflow checks out main with 100 commits of history. This report
never infers success from a workflow conclusion, scheduled run or PR check.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Iterable, Iterator
from typing import TypedDict
import json
import subprocess
from datetime import datetime, timezone

WORKFLOWS = ("tests", "quality", "codegen", "docs-deploy", "docs-index")
REQUIRED = {"pytest (offline, parallel)", "pytest (whole-game oracles)"}


JobReader = Callable[[dict], list[dict]]


class Integration(TypedDict):
    revision: str
    run: int
    attempt: int
    job_ids: dict[str, int]
    checks: dict[str, dict]


def api(path: str) -> dict:
    response = json.loads(subprocess.check_output(["gh", "api", "repos/{owner}/{repo}/" + path]))
    if not isinstance(response, dict):
        raise ValueError("Expected a GitHub API response object")
    return response


def has_attempt(run: object) -> bool:
    """IDs must be positive integers. JSON booleans and 1.0 compare equal to 1."""
    return (
        isinstance(run, dict)
        and type(run.get("id")) is int
        and run["id"] > 0
        and type(run.get("run_attempt")) is int
        and run["run_attempt"] > 0
        and isinstance(run.get("head_sha"), str)
        and bool(run["head_sha"].strip())
    )


def latest_attempts(runs: Iterable[dict]) -> list[dict]:
    """A prior attempt cannot supply evidence for a rerun, regardless of input order."""
    by_id: dict[int, dict] = {}
    seen = set()
    for run in runs:
        if not has_attempt(run):
            # Skipping an unidentifiable run could silently select an earlier success.
            return []
        key = run["id"], run["run_attempt"]
        if key in seen:
            # Conflicting conclusions on the same attempt have no safe order.
            return []
        seen.add(key)
        previous = by_id.get(run["id"])
        if previous is not None and any(
            previous.get(field) != run.get(field) for field in ("head_sha", "event", "head_branch", "path")
        ):
            return []
        if previous is None or run["run_attempt"] > previous["run_attempt"]:
            by_id[run["id"]] = run
    return [by_id[key] for key in sorted(by_id, reverse=True)]


def attempt_jobs(run: dict, rows: object) -> list[dict]:
    """Reject the entire projection if even one job belongs to a different attempt.

    Dropping just that row could hide a duplicate or activate a legacy fallback.
    """
    if not has_attempt(run) or not isinstance(rows, list):
        return []
    ids: set[int] = set()
    for job in rows:
        if (
            not isinstance(job, dict)
            or type(job.get("run_id")) is not int
            or type(job.get("run_attempt")) is not int
            or job["run_id"] != run["id"]
            or job["run_attempt"] != run["run_attempt"]
            or job.get("head_sha") != run["head_sha"]
        ):
            return []
        # A legacy projection can omit IDs, but a page carrying them must
        # identify each job exactly once, even across different job names.
        if "id" in job:
            identity = job["id"]
            if type(identity) is not int or identity <= 0 or identity in ids:
                return []
            ids.add(identity)
    return rows


def _workflow_status(run: dict) -> str:
    if run["status"] != "completed":
        return run["status"]
    return run.get("conclusion") or "unknown"


def history(
    commits: Iterable[str], runs: Iterable[dict], fetch_jobs: JobReader
) -> Iterator[tuple[int, str, str, dict | None]]:
    """Pick the latest push per commit and inspect jobs for that exact run attempt."""
    by_commit: dict[str, dict] = {}
    for candidate in latest_attempts(runs):
        # Legacy callers pass records from the workflow-specific endpoint without a path.
        if (
            candidate["event"] == "push"
            and candidate["head_branch"] == "main"
            and candidate.get("path", ".github/workflows/tests.yml") == ".github/workflows/tests.yml"
        ):
            by_commit.setdefault(candidate["head_sha"], candidate)
    for distance, sha in enumerate(commits):
        run = by_commit.get(sha)
        if not run:
            yield distance, sha, "no push run in window", None
            continue
        outcome = _workflow_status(run)
        if run["status"] == "completed" and outcome == "success":
            matches = [job for job in attempt_jobs(run, fetch_jobs(run)) if job.get("name") in REQUIRED]
            if (
                {job["name"] for job in matches} == REQUIRED
                and len(matches) == len(REQUIRED)
                and all(job.get("conclusion") == "success" for job in matches)
            ):
                yield distance, sha, "verified", run
                return
            outcome = "missing or unsuccessful job"
        yield distance, sha, outcome, run


def jobs(run: dict) -> list[dict]:
    if not has_attempt(run):
        return []
    page = api(f"actions/runs/{run['id']}/attempts/{run['run_attempt']}/jobs?per_page=100")
    # The small main and live workflows must fit one page. Never hide a duplicate.
    if not isinstance(page, dict) or type(page.get("total_count")) is not int:
        return []
    rows = page.get("jobs")
    if not isinstance(rows, list) or not 0 <= page["total_count"] == len(rows) <= 100:
        return []
    return attempt_jobs(run, rows)


def timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _main_pushes(runs: Iterable[dict]) -> dict[tuple[str, str], dict]:
    """Index only the newest attempt per revision and workflow on main."""
    latest = {}
    for run in reversed(latest_attempts(runs)):
        if run["event"] == "push" and run["head_branch"] == "main":
            latest[run["head_sha"], run["path"]] = run

    return latest


def observed_test_runs(commits: Iterable[str], runs: Iterable[dict]) -> list[dict]:
    """Keep superseded and pending attempts visible even if no complete pair is available."""
    rows = list(runs)
    if not latest_attempts(rows):
        return []
    by_sha: dict[str, list[dict]] = {}
    for run in sorted(rows, key=lambda r: (r["id"], r["run_attempt"]), reverse=True):
        if run["event"] == "push" and run["head_branch"] == "main" and run["path"] == ".github/workflows/tests.yml":
            by_sha.setdefault(run["head_sha"], []).append(run)
    attempts = []
    for sha in commits:
        for run in by_sha.get(sha, []):
            attempts.append(
                {
                    "revision": sha,
                    "run": run["id"],
                    "attempt": run["run_attempt"],
                    "workflow_status": _workflow_status(run),
                }
            )
    return attempts


def _job_ids(run: dict, selected: list[dict]) -> dict[str, int] | None:
    """Bind Actions links to the advertised job IDs, including legacy URL-only captures."""
    result = {}
    for job in selected:
        prefix, sep, suffix = str(job.get("html_url", "")).rpartition("/job/")
        if not sep or not suffix.isascii() or not suffix.isdecimal() or int(suffix) <= 0:
            return None
        job_id = int(suffix)
        if not prefix or prefix != run.get("html_url"):
            return None
        if "id" in job and (type(job["id"]) is not int or job["id"] != job_id):
            return None
        result[job["name"]] = job_id
    return result if len(set(result.values())) == len(REQUIRED) else None


def _integrations(commits: Iterable[str], runs: Iterable[dict], fetch_jobs: JobReader) -> Iterator[Integration]:
    """Inspect oldest first. Keep failures visible even if a later push passed."""
    latest = _main_pushes(runs)
    for sha in commits:
        run = latest.get((sha, ".github/workflows/tests.yml"))
        if not run or run["conclusion"] not in {"success", "failure"} or run["status"] != "completed":
            continue
        selected = [job for job in attempt_jobs(run, fetch_jobs(run)) if job.get("name") in REQUIRED]
        if len(selected) != len(REQUIRED) or {j["name"] for j in selected} != REQUIRED:
            continue
        if any(j.get("conclusion") not in {"failure", "success"} for j in selected):
            continue
        identities = _job_ids(run, selected)
        if identities is None:
            continue
        evidence = {}
        for name in WORKFLOWS:
            entry = latest.get((sha, f".github/workflows/{name}.yml"))
            if entry:
                evidence[name] = {"status": entry["conclusion"] or entry["status"], "url": entry["html_url"]}
            else:
                evidence[name] = {"status": "not observed"}
        for job in selected:
            evidence[job["name"]] = {"status": job["conclusion"], "url": job["html_url"]}
        yield {
            "revision": sha,
            "run": run["id"],
            "attempt": run["run_attempt"],
            "job_ids": identities,
            "checks": evidence,
        }


def first_integration(commits: Iterable[str], runs: Iterable[dict], fetch_jobs: JobReader) -> Integration | None:
    """Keep the first complete pair among latest attempts, including failures."""
    return next(_integrations(commits, runs, fetch_jobs), None)


def integration_history(
    commits: Iterable[str], runs: Iterable[dict], fetch_jobs: JobReader
) -> tuple[Integration | None, Integration | None]:
    """Show recovery separately. Never splice individual jobs from two attempts."""
    attempts = _integrations(commits, runs, fetch_jobs)
    first = next(attempts, None)
    if first is None:
        return None, None

    def green(pair: Integration) -> bool:
        return all(pair["checks"][key]["status"] == "success" for key in (*REQUIRED, "tests"))

    passing = first if green(first) else next((pair for pair in attempts if green(pair)), None)
    return first, passing


def _docs_filter(workflow: str | bytes, paths: list[str]) -> bool:
    """Prove exclusion only for the exact paths and directory globs used here."""
    import yaml

    try:
        triggers = yaml.safe_load(workflow)
        push = triggers.get("on", triggers.get(True))["push"]
        patterns = push["paths"]
    except (AttributeError, KeyError, TypeError, yaml.YAMLError):
        return False
    if not isinstance(patterns, list) or not patterns or not paths or not all(paths):
        return False
    for pattern in patterns:
        if not isinstance(pattern, str) or not pattern:
            return False
        directory = pattern.endswith("/**")
        literal = pattern[:-2] if directory else pattern
        if not literal or not all(char.isalnum() or char in "-_./" for char in literal):
            return False
        if any(path.startswith(literal) if directory else path == literal for path in paths):
            return False
    return True


def _git(*args: str) -> str:
    return subprocess.check_output(["git", *args], text=True, stderr=subprocess.DEVNULL)


def explain_docs(result: Integration, commits: list[str], runs: list[dict]) -> None:
    """Annotate absent docs checks only across an observed parent-to-child push.

    An older deployment is context, never evidence that this revision passed.
    A shallow clone or an unobserved push boundary leaves the check unresolved.
    """
    sha = result["revision"]
    checks = result["checks"]
    missing = [name for name in ("docs-deploy", "docs-index") if checks[name]["status"] == "not observed"]
    if not missing:
        return
    earlier = commits[commits.index(sha) + 1 :]
    pushes = [run for run in runs if run["event"] == "push" and run["head_branch"] == "main"]
    observed = {run["head_sha"] for run in pushes if run["path"] == ".github/workflows/tests.yml"}
    if not earlier or earlier[0] not in observed:
        return
    parent = earlier[0]
    try:
        paths = _git("diff", "--name-only", "--no-renames", "-z", parent, sha).rstrip("\0").split("\0")
        for name in missing:
            source = f".github/workflows/{name}.yml"
            if not _docs_filter(_git("show", f"{sha}:{source}"), paths):
                continue
            info: dict = {"status": "path-filtered", "compared_to": parent}
            previous = [r for r in pushes if r["path"] == source and r["head_sha"] in earlier]
            if previous:
                last = min(previous, key=lambda r: (earlier.index(r["head_sha"]), -r["id"]))
                info["previous_run"] = {
                    "revision": last["head_sha"],
                    "url": last["html_url"],
                    "status": last["conclusion"] or last["status"],
                }
            checks[name] = info
    except (subprocess.CalledProcessError, UnicodeError, ImportError):
        return


def report_containing(revision: str) -> None:
    """Resolve the first full test attempt on the merge or a first-parent descendant."""
    if not revision.strip():
        raise SystemExit("Supply a merge revision.")
    start = subprocess.check_output(
        ["git", "rev-parse", "--verify", "--end-of-options", revision + "^{commit}"], text=True
    ).strip()
    commits = subprocess.check_output(
        ["git", "rev-list", "--first-parent", "--max-count=100", "origin/main"], text=True
    ).splitlines()
    if start not in commits:
        raise SystemExit("Fetch origin/main and supply a merge in its last 100 first-parent commits.")
    candidates = list(reversed(commits[: commits.index(start) + 1]))
    runs = []
    for name in WORKFLOWS:
        runs.extend(api(f"actions/workflows/{name}.yml/runs?branch=main&event=push&per_page=100")["workflow_runs"])
    result, passing = integration_history(candidates, runs, jobs)
    if result:
        explain_docs(result, commits, runs)
    if passing is not None and passing is not result:
        explain_docs(passing, commits, runs)
    print(
        json.dumps(
            {
                "merge": start,
                "integration": result,
                "first_passing_pair": passing,
                "observed_test_runs": observed_test_runs(candidates, runs),
            },
            indent=2,
        )
    )
    if not result:
        raise SystemExit("No completed pair observed in the available main push history.")
    if any(c["status"] not in {"success", "path-filtered"} for c in result["checks"].values()):
        raise SystemExit("One or more checks on that revision were missing, pending or unsuccessful.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--contains", metavar="MERGE", help="report the first full main push containing a merge")
    args = parser.parse_args()
    if args.contains:
        return report_containing(args.contains)
    commits = subprocess.check_output(
        ["git", "rev-list", "--first-parent", "--max-count=100", "HEAD"], text=True
    ).splitlines()
    runs = api("actions/workflows/tests.yml/runs?branch=main&event=push&per_page=100")["workflow_runs"]
    print("### Main integration history")
    print("Offline and whole-game jobs on the same push attempt. Live data is separate.\n")
    print("| Revision | Status | Workflow startup | Run |\n|---|---|---|---|")
    for distance, sha, state, run in history(commits, runs, jobs):
        delay = link = "—"
        if run:
            link = f"[{run['id']}]({run['html_url']})"
            if run.get("run_started_at") and run["run_attempt"] == 1:
                delay = f"{(timestamp(run['run_started_at']) - timestamp(run['created_at'])).total_seconds():.0f}s"
        print(f"| {sha[:12]} | {state} | {delay} | {link} |")
        if state == "verified" and run is not None:
            age = datetime.now(timezone.utc) - timestamp(run["updated_at"])
            print(
                f"\nLast verified main: {sha} · {distance} newer first-parent commits · updated {age.total_seconds() / 3600:.1f} hours ago."
            )
            return
    print("\nNo fully verified push found within the available history (up to 100 commits and 100 push runs).")


if __name__ == "__main__":
    main()
