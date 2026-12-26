"""Report both integration checks on the first-parent history of main.

Usage: gh auth login, then python tools/main_checks.py (from the checkout).
In CI the workflow checks out main with 100 commits of history. This report
never infers success from a workflow conclusion, scheduled run or PR check.
"""

from __future__ import annotations

import argparse
import json
import subprocess
from datetime import datetime, timezone

WORKFLOWS = ("tests", "quality", "codegen", "docs-deploy", "docs-index")
REQUIRED = {"pytest (offline, parallel)", "pytest (whole-game oracles)"}


def api(path):
    return json.loads(subprocess.check_output(["gh", "api", "repos/{owner}/{repo}/" + path]))


def history(commits, runs, fetch_jobs):
    """Pick the latest push per commit and inspect jobs for that exact run attempt."""
    by_commit = {}
    for run in sorted(runs, key=lambda r: r["id"], reverse=True):
        if run["event"] == "push" and run["head_branch"] == "main":
            by_commit.setdefault(run["head_sha"], run)
    for distance, sha in enumerate(commits):
        run = by_commit.get(sha)
        if not run:
            yield distance, sha, "no push run in window", None
            continue
        outcome = run["conclusion"] or run["status"]
        if run["status"] == "completed" and outcome == "success":
            jobs = fetch_jobs(run)
            matches = [job for job in jobs if job["name"] in REQUIRED]
            if (
                {job["name"] for job in matches} == REQUIRED
                and len(matches) == len(REQUIRED)
                and all(
                    job["conclusion"] == "success"
                    and job["head_sha"] == sha
                    and job["run_id"] == run["id"]
                    and job["run_attempt"] == run["run_attempt"]
                    for job in matches
                )
            ):
                yield distance, sha, "verified", run
                return
            outcome = "missing or unsuccessful job"
        yield distance, sha, outcome, run


def jobs(run):
    return api(f"actions/runs/{run['id']}/attempts/{run['run_attempt']}/jobs?per_page=100")["jobs"]


def timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def first_integration(commits, runs, fetch_jobs):
    """Inspect oldest first. Keep failures visible even if a later push passed."""
    latest = {}
    for run in sorted(runs, key=lambda r: r["id"]):
        if run["event"] == "push" and run["head_branch"] == "main":
            latest[run["head_sha"], run["path"]] = run

    for sha in commits:
        run = latest.get((sha, ".github/workflows/tests.yml"))
        if not run or run["conclusion"] not in {"success", "failure"} or run["status"] != "completed":
            continue
        selected = [job for job in fetch_jobs(run) if job["name"] in REQUIRED]
        if len(selected) != len(REQUIRED) or {j["name"] for j in selected} != REQUIRED:
            continue
        if any(
            j["head_sha"] != sha
            or j["run_id"] != run["id"]
            or j["run_attempt"] != run["run_attempt"]
            or j["conclusion"] not in {"failure", "success"}
            for j in selected
        ):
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
        return {"revision": sha, "checks": evidence}
    return None


def report_containing(revision):
    """Resolve the first full test attempt on the merge or a first-parent descendant."""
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
    result = first_integration(candidates, runs, jobs)
    print(json.dumps({"merge": start, "integration": result}, indent=2))
    if not result:
        raise SystemExit("No completed pair observed in the available main push history.")
    if any(c["status"] != "success" for c in result["checks"].values()):
        raise SystemExit("One or more checks on that revision were missing, pending or unsuccessful.")


def main():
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
        if state == "verified":
            age = datetime.now(timezone.utc) - timestamp(run["updated_at"])
            print(
                f"\nLast verified main: {sha} · {distance} newer first-parent commits · updated {age.total_seconds() / 3600:.1f} hours ago."
            )
            return
    print("\nNo fully verified push found within the available history (up to 100 commits and 100 push runs).")


if __name__ == "__main__":
    main()
