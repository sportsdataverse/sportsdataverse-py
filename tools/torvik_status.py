"""Check scheduled Torvik coverage independently of live-suite and manual results."""

from __future__ import annotations

import json

from typing import TYPE_CHECKING

if TYPE_CHECKING or __package__:
    from .main_checks import api, attempt_jobs, jobs
else:
    from main_checks import api, attempt_jobs, jobs


def scheduled_result(run: dict, rows: list[dict]) -> dict:
    if (
        run["event"] != "schedule"
        or run["head_branch"] != "main"
        or run.get("path", ".github/workflows/live-tests-cron.yml") != ".github/workflows/live-tests-cron.yml"
    ):
        raise ValueError("expected a scheduled main run")
    markers = {"Torvik ZIP passed coverage": "passed", "Torvik ZIP failed coverage": "failed"}
    observed = [
        markers[step["name"]]
        for job in attempt_jobs(run, rows)
        for step in job.get("steps", [])
        if step["name"] in markers and step["conclusion"] == "success"
    ]
    return {
        "run": run.get("id"),
        "attempt": run.get("run_attempt"),
        "revision": run.get("head_sha"),
        "scheduled_at": run["created_at"],
        "suite": run["conclusion"] or run["status"],
        "torvik": observed[0] if len(observed) == 1 else "unverified",
    }


if __name__ == "__main__":
    runs = api("actions/workflows/live-tests-cron.yml/runs?event=schedule&branch=main&per_page=1")
    if not runs["workflow_runs"]:
        raise SystemExit("No scheduled run found")
    run = runs["workflow_runs"][0]
    report = scheduled_result(run, jobs(run))
    report["issue_1630"] = api("issues/1630")["state"]
    print(json.dumps(report, indent=2))
    raise SystemExit(0 if report["torvik"] == "passed" else 1)
