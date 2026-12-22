"""Read the last seven days of CI evidence. No workflow result is modified.

Run with gh authenticated for Actions read access. Only the run metadata from
GitHub supplies the branch, event, attempt and revision. Never execute PR files.
"""

from __future__ import annotations

import io
import json
import subprocess
import zipfile
from datetime import datetime, timedelta, timezone

if __package__:
    from .main_checks import history, jobs, timestamp
else:
    from main_checks import history, jobs, timestamp


def fetch(path):
    return subprocess.check_output(["gh", "api", "repos/{owner}/{repo}/actions/" + path])


def pages(path, key):
    separator = "&" if "?" in path else "?"
    for page in range(1, 11):
        rows = json.loads(fetch(f"{path}{separator}per_page=100&page={page}"))[key]
        yield from rows
        if len(rows) < 100:
            return
    raise RuntimeError("Actions query exceeded 1,000 rows. Split the time window.")


def read_results(blob):
    with zipfile.ZipFile(io.BytesIO(blob)) as archive:
        info = archive.getinfo("mutation-results.json")
        if info.file_size > 2_000_000:
            raise ValueError("oversized mutation report")
        return json.loads(archive.read(info))


def reports_for(runs, start):
    # GitHub limits the general artifact listing. Exact names avoid scanning
    # unrelated wheels, coverage reports and logs in high-volume repositories.
    attempts = {r["run_attempt"] for r in runs.values() if r["event"] in {"pull_request", "merge_group"}}
    for attempt in attempts:
        for artifact in pages(f"artifacts?name=mutation-pr-{attempt}", "artifacts"):
            if artifact["created_at"] < start:
                break
            yield artifact
    for run in runs.values():
        if run["event"] == "schedule" and run["head_branch"] == "main":
            yield from pages(f"runs/{run['id']}/artifacts", "artifacts")


def evidence(runs, artifacts):
    for item in artifacts:
        run = runs.get((item.get("workflow_run") or {}).get("id"))
        if not run or item["expired"]:
            continue
        nightly = run["event"] == "schedule" and run["head_branch"] == "main"
        if not nightly and run["event"] not in {"pull_request", "merge_group"}:
            continue
        prefix = "mutation-nightly-" if nightly else "mutation-pr-"
        if item["name"].startswith(prefix) and item["name"].endswith(f"-{run['run_attempt']}"):
            rows = read_results(fetch(f"artifacts/{item['id']}/zip"))
            yield run, rows


def reconcile(reports):
    """Show observed nightly coverage, never infer that a PR itself was tested."""
    deferred = {}
    for run, rows in sorted(reports, key=lambda pair: pair[0]["created_at"]):
        for row in rows:
            key = row["id"], row["definition"]
            if run["event"] != "schedule":
                if row["status"] == "untested":
                    if key not in deferred or deferred[key].get("outcome") == "killed":
                        deferred[key] = {"id": row["id"], "since": run["created_at"], "run": run["id"]}
                continue
            if key in deferred and run["created_at"] > deferred[key]["since"]:
                entry = deferred[key]
                entry.update(nightly=run["id"], revision=run["head_sha"], outcome=row["status"])
    return sorted(deferred.values(), key=lambda case: case["since"])


def queue(runs):
    newer = set()
    result = []
    for run in sorted(runs, key=lambda r: r["id"], reverse=True):
        delay = None
        if run.get("run_started_at") and run["run_attempt"] == 1:
            delay = (timestamp(run["run_started_at"]) - timestamp(run["created_at"])).total_seconds()
        result.append(
            {
                "run": run["id"],
                "revision": run["head_sha"],
                "queue_seconds": delay,
                "status": run["conclusion"] or run["status"],
                "cancelled_with_newer_push": run["conclusion"] == "cancelled" and bool(newer),
            }
        )
        newer.add(run["head_sha"])
    return result


def main():
    start = (datetime.now(timezone.utc) - timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%SZ")
    pushes = list(pages(f"workflows/tests.yml/runs?branch=main&event=push&created=%3E%3D{start}", "workflow_runs"))
    runs = {r["id"]: r for r in pages(f"workflows/quality.yml/runs?created=%3E%3D{start}", "workflow_runs")}
    reports = list(evidence(runs, reports_for(runs, start)))
    cases = reconcile(reports)
    pending = [case for case in cases if case.get("outcome") != "killed"]
    commits = subprocess.check_output(
        ["git", "rev-list", "--first-parent", "-100", "origin/main"], text=True
    ).splitlines()
    lag = next((n for n, _, status, _ in history(commits, pushes, jobs) if status == "verified"), None)
    print(
        json.dumps(
            {
                "since": start,
                "mutation_artifacts": len(reports),
                "verified_main_lag": lag,
                "pushes": queue(pushes),
                "oldest_outstanding": next(iter(pending), None),
                "deferred_cases": cases,
                "scope": "Observed artifacts only. Nightly outcomes apply to the listed main revision, not the PR.",
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
