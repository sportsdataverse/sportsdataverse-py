"""Report both integration checks on the first-parent history of main.

Usage: gh auth login, then python tools/main_checks.py (from the checkout).
In CI the workflow checks out main with 100 commits of history. This report
never infers success from a workflow conclusion, scheduled run or PR check.
"""

from __future__ import annotations

import json
import subprocess
from datetime import datetime, timezone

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
        if outcome == "success":
            jobs = fetch_jobs(run)
            matches = [job for job in jobs if job["name"] in REQUIRED]
            if (
                {job["name"] for job in matches} == REQUIRED
                and len(matches) == len(REQUIRED)
                and all(job["conclusion"] == "success" and job["head_sha"] == sha for job in matches)
            ):
                yield distance, sha, "verified", run
                return
            outcome = "missing or unsuccessful job"
        yield distance, sha, outcome, run


def jobs(run):
    return api(f"actions/runs/{run['id']}/attempts/{run['run_attempt']}/jobs?per_page=100")["jobs"]


def timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def main():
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
