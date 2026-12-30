"""Verify the scheduled Torvik, live and notebook results together.

Require the complete notebook collection, including on older runs that masked step failures.
Run from a full checkout with python -m tools.live_status.
"""

from __future__ import annotations

import argparse
import io
import json
import os
import re
import zipfile

from tools.live_inventory import compare
from tools.main_checks import api, attempt_jobs, has_attempt, timestamp
from tools.torvik_status import scheduled_result
from tools.weekly_checks import WBB_EXPORT_REPAIR, Audit, artifact, included, pages, scheduled_exports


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


_ARCHIVE_ERRORS = (ValueError, TypeError, KeyError, OSError, zipfile.BadZipFile, RuntimeError)


def notebook_result(run: dict, audit: Audit, files: list[dict]) -> dict:
    if not has_attempt(run) or run["status"] != "completed":
        return {"unverified": "incomplete run"}
    name = f"pytest-notebooks-log-{run['id']}-{run['run_attempt']}"
    # Old unscoped logs can attest only to the first attempt.
    if run["run_attempt"] == 1 and not any(item["name"] == name for item in files):
        name = "pytest-notebooks-log"
    return _notebook_archive(run, audit, files, name)


def _notebook_archive(run: dict, audit: Audit, files: list[dict], name: str) -> dict:
    try:
        blob, proof = artifact(run, audit, files, name)
        return {**notebook_summary(blob), **proof}
    except _ARCHIVE_ERRORS as exc:
        return {"unverified": str(exc)}


def _unique(pairs: list[tuple[str, object]]) -> dict:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate inventory key")
    return result


def inventory_result(run: dict, audit: Audit, files: list[dict]) -> dict:
    """Require both scheduled partitions to cover the independent collection exactly."""
    reports = {}
    proofs = {}
    try:
        for lane in ("mlb", "other", "reference"):
            stem = f"inventory-{lane}"
            name = f"{stem}-{run['id']}-{run['run_attempt']}"
            blob, proofs[lane] = artifact(run, audit, files, name)
            with zipfile.ZipFile(io.BytesIO(blob)) as archive:
                if archive.namelist() != [stem + ".json"] or archive.infolist()[0].file_size > 32_000_000:
                    raise ValueError(f"unexpected {lane} inventory archive")
                data = json.loads(archive.read(stem + ".json"), object_pairs_hook=_unique)
            if not isinstance(data, dict) or (data.get("run"), data.get("attempt"), data.get("revision")) != (
                str(run["id"]),
                str(run["run_attempt"]),
                run["head_sha"],
            ):
                raise ValueError(f"wrong {lane} run, attempt or revision")
            reports[lane] = data
        return dict(compare(**reports), receipts=proofs)
    except _ARCHIVE_ERRORS as exc:
        return {"unverified": str(exc)}


def _job_evidence(rows: list[dict], step_name: str) -> dict | None:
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


def _delivery(jobs: list[dict], label: str) -> str | None:
    """An optional upload failure is evidence loss, independent of provider status."""
    missing = [step for job in jobs for step in job["steps"] if step["name"] == f"Report missing {label} inventory"]
    if any(step.get("conclusion") == "success" for step in missing):
        return "failure"
    steps = [
        step for job in jobs for step in job["steps"] if step.get("name") == f"Upload {label} selection and outcomes"
    ]
    return steps[0].get("conclusion") if len(steps) == 1 else None


def pending_responses(inventory: dict) -> list[str]:
    """A passing marked test alone cannot demonstrate a provider response."""
    counts = inventory.get("passed_with_response", {})
    return [lane for lane in ("mlb", "other") if not counts.get(lane)]


def _complete(inventory: dict, notebook: dict) -> bool:
    return (
        notebook.get("passed") is True
        and inventory.get("reference_checked") is True
        and inventory.get("both_partitions_succeeded") is True
    )


def live_report(run: dict, jobs: list[dict], notebook: dict, inventory: dict | None = None) -> dict:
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
    inventory = inventory or {}
    passed = (
        _complete(inventory, notebook)
        and repaired
        and includes_wbb
        and export == "success"
        and result["suite"] == "success"
        and result["torvik"] == "passed"
        and live == "success"
        and mlb_job is not None
        and mlb == "success"
        and mlb_job["step"] == "success"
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
        inventory=inventory,
        pending_response_lanes=pending_responses(inventory),
        inventory_steps={lane: _delivery(jobs, lane) for lane in ("mlb", "other")},
        live_job=live_job,
        mlb_job=mlb_job,
        notebook=notebook,
        notebook_step=notebook_status,
        job_seconds=elapsed,
        # Delivery and observed network responses are distinct. Only the latter
        # allows a provider-recovery claim, regardless of the notebook job.
        recovered=passed and not pending_responses(inventory),
    )


def check_delivery(run: dict, audit: Audit) -> dict:
    """Check this run's artifacts before closure, while the workflow is still running."""
    if not has_attempt(run) or run["run_attempt"] != 1:
        raise ValueError("expected a first attempt")
    files = list(pages(f"runs/{run['id']}/artifacts", "artifacts", audit))
    inventory = inventory_result(run, audit, files)
    notebook = _notebook_archive(run, audit, files, f"pytest-notebooks-log-{run['id']}-1")
    # Older receipts only attest to execution. A current marked inventory
    # must also supply direct response evidence before automatic closure.
    verified = not audit.errors and _complete(inventory, notebook)
    if inventory.get("markers_checked") and pending_responses(inventory):
        verified = False
    return dict(
        verified=verified,
        inventory=inventory,
        notebook=notebook,
        unavailable=audit.errors,
        pending_response_lanes=pending_responses(inventory),
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check-log", type=argparse.FileType("r", encoding="utf-8"))
    parser.add_argument(
        "--check-delivery", action="store_true", help="require this scheduled run's receipts before issue closure"
    )
    args = parser.parse_args()
    if args.check_delivery:
        run = dict(
            id=int(os.environ["GITHUB_RUN_ID"]),
            head_sha=os.environ["GITHUB_SHA"],
            run_attempt=int(os.environ["GITHUB_RUN_ATTEMPT"]),
        )
        result = check_delivery(run, Audit())
        print(json.dumps(result, indent=2))
        return 0 if result["verified"] else 1
    if args.check_log:
        with args.check_log as stream:
            result = parse_summary(stream.read())
        print(json.dumps(result))
        return 0 if result["passed"] else 1
    run = api("actions/workflows/live-tests-cron.yml/runs?event=schedule&branch=main&per_page=1")["workflow_runs"][0]
    audit = Audit()
    files = list(pages(f"runs/{run['id']}/artifacts", "artifacts", audit))
    result = live_report(run, audit.jobs(run), notebook_result(run, audit, files), inventory_result(run, audit, files))
    if has_attempt(run) and run["run_attempt"] > 1:
        first = dict(run, run_attempt=1)
        result["first_attempt_jobs"] = [
            {"id": job["id"], "name": job["name"], "conclusion": job["conclusion"]} for job in audit.jobs(first)
        ]
    if audit.errors:
        result.update(recovered=False, unavailable=audit.errors)
    print(json.dumps(result, indent=2))
    return 0 if result["recovered"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
