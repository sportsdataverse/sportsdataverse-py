"""Verify the scheduled Torvik, live and notebook results together.

Require the complete notebook collection, including on older runs that masked step failures.
Run from a full checkout with python -m tools.live_status.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import re
import zipfile

from tools.main_checks import api, attempt_jobs, has_attempt, timestamp
from tools.torvik_status import scheduled_result
from tools.weekly_checks import WBB_EXPORT_REPAIR, Audit, included, pages, scheduled_exports


# A partial notebook collection can be green even when a tutorial disappeared.
MIN_NOTEBOOKS = 32


def notebook_summary(blob: bytes) -> dict:
    with zipfile.ZipFile(io.BytesIO(blob)) as archive:
        if archive.namelist() != ["pytest-notebooks.log"]:
            raise ValueError("unexpected notebook archive")
        entry = archive.infolist()[0]
        if entry.file_size > 16_000_000:
            raise ValueError("oversized notebook log")
        log = archive.read(entry).decode("utf-8", errors="replace")
    return parse_summary(log)


def parse_summary(log: str) -> dict:
    """Check the final pytest line, including the minimum collection size."""
    last = log.strip().splitlines()[-1:] or [""]
    summary = last[0].strip("= ")
    result = re.fullmatch(r"([0-9]+ [a-z]+(?:, [0-9]+ [a-z]+)*) in ([0-9]+(?:\.[0-9]+)?)s(?: \([0-9:]+\))?", summary)
    if not result:
        raise ValueError("missing final notebook pytest summary")
    fields = [item.split() for item in result[1].split(", ")]
    counts = {label: int(n) for n, label in fields}
    if len(counts) != len(fields):
        raise ValueError("duplicate notebook pytest counts")
    clean = set(counts) <= {"passed", "warning", "warnings"} and counts.get("passed", 0) >= MIN_NOTEBOOKS
    return {"counts": counts, "seconds": float(result[2]), "passed": clean}


def notebook_result(run, audit):
    # Notebook artifacts have no attempt suffix. Never attribute an earlier log to a rerun.
    if not has_attempt(run) or run["run_attempt"] != 1 or run["status"] != "completed":
        return {"unverified": "not a completed first attempt"}
    files = [f for f in pages(f"runs/{run['id']}/artifacts", "artifacts", audit) if f["name"] == "pytest-notebooks-log"]
    if len(files) != 1 or files[0]["expired"]:
        return {"unverified": "missing, duplicate or expired notebook log"}
    artifact = files[0]
    source = artifact["workflow_run"]
    if source["id"] != run["id"] or source["head_sha"] != run["head_sha"]:
        return {"unverified": "notebook revision mismatch"}
    blob = audit.read(f"artifacts/{artifact['id']}/zip")
    if blob is None or artifact.get("digest") != "sha256:" + hashlib.sha256(blob).hexdigest():
        return {"unverified": "notebook download or checksum failure"}
    try:
        return notebook_summary(blob)
    except (ValueError, zipfile.BadZipFile, RuntimeError) as exc:
        return {"unverified": str(exc)}


def _job_evidence(rows, step_name):
    """Only a unique job with a unique test step can attest to a scheduled result."""
    if len(rows) != 1:
        return None
    job = rows[0]
    steps = [step for step in job.get("steps", []) if step["name"] == step_name]
    return {
        "id": job.get("id"),
        "attempt": job["run_attempt"],
        "job": job["conclusion"],
        "step": steps[0]["conclusion"] if len(steps) == 1 else None,
    }


def _delivery(jobs, label):
    """An optional upload failure is evidence loss, independent of provider status."""
    missing = [step for job in jobs for step in job["steps"] if step["name"] == f"Report missing {label} inventory"]
    if any(step.get("conclusion") == "success" for step in missing):
        return "failure"
    steps = [
        step for job in jobs for step in job["steps"] if step.get("name") == f"Upload {label} selection and outcomes"
    ]
    return steps[0].get("conclusion") if len(steps) == 1 else None


def live_report(run, jobs, notebook):
    if run["path"] != ".github/workflows/live-tests-cron.yml":
        raise ValueError("unexpected live workflow")
    jobs = attempt_jobs(run, jobs)
    matching = [job for job in jobs if job["name"].startswith("pytest --live (")]
    result = scheduled_result(run, matching)
    live_job = _job_evidence(matching, "Run remaining live tests")
    live = live_job["step"] if live_job else None
    # The live job excludes tests/mlb. A green setup or artifact upload cannot vouch for pytest.
    mlb_job = _job_evidence([job for job in jobs if job["name"] == "MLB live tests"], "Run MLB live tests")
    mlb = mlb_job["job"] if mlb_job else None
    separate = [job for job in jobs if job["name"] == "example notebooks"]
    # Older schedules ran nbmake inside the live job.
    owners = separate or matching
    notebook_steps = [
        step for job in owners for step in job["steps"] if step["name"] == "Run example notebooks (nbmake)"
    ]
    notebook_status = notebook_steps[0]["conclusion"] if len(owners) == len(notebook_steps) == 1 else None
    elapsed = None
    if len(matching) == 1 and matching[0]["completed_at"] and matching[0]["started_at"]:
        elapsed = (timestamp(matching[0]["completed_at"]) - timestamp(matching[0]["started_at"])).total_seconds()
    repaired = included("77495af7d3b6", run.get("head_sha"))
    export = scheduled_exports(run, jobs, matching)
    includes_wbb = included(WBB_EXPORT_REPAIR, run.get("head_sha"))
    passed = (
        repaired
        and includes_wbb
        and export == "success"
        and result["suite"] == "success"
        and result["torvik"] == "passed"
        and live == "success"
        and mlb == "success"
        and mlb_job["step"] == "success"
        and notebook.get("passed") is True
        and notebook_status == "success"
        and owners[0]["conclusion"] == "success"
        and len(matching) == 1
        and matching[0]["conclusion"] == "success"
    )
    return dict(
        result,
        includes_repair=repaired,
        includes_wbb_export_repair=includes_wbb,
        wbb_export=export,
        live=live,
        mlb=mlb,
        inventory_steps={lane: _delivery(jobs, lane) for lane in ("mlb", "other")},
        live_job=live_job,
        mlb_job=mlb_job,
        notebook=notebook,
        notebook_step=notebook_status,
        job_seconds=elapsed,
        recovered=passed,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check-log", type=argparse.FileType("r", encoding="utf-8"))
    args = parser.parse_args()
    if args.check_log:
        with args.check_log as stream:
            result = parse_summary(stream.read())
        print(json.dumps(result))
        return 0 if result["passed"] else 1
    run = api("actions/workflows/live-tests-cron.yml/runs?event=schedule&branch=main&per_page=1")["workflow_runs"][0]
    audit = Audit()
    result = live_report(run, audit.jobs(run), notebook_result(run, audit))
    if audit.errors:
        result.update(recovered=False, unavailable=audit.errors)
    print(json.dumps(result, indent=2))
    return 0 if result["recovered"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
