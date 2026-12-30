import json
import subprocess
from pathlib import Path

import pytest

from tools.live_status import live_report
from tools.main_checks import REQUIRED, first_integration, history, jobs as main_jobs
from tools.nightly_status import audit_nightly
from tools.torvik_status import scheduled_result
from tools.weekly_checks import Audit, coverage, queue, scheduled_exports


CI = Path(__file__).parents[1] / "fixtures/ci"


def _page(jobs):
    return json.dumps({"total_count": len(jobs), "jobs": jobs}).encode()


def test_same_push_capture_drives_weekly_and_main_reports(tmp_path, monkeypatch):
    records = json.loads(Path(__file__).with_name("main_attempts.json").read_text())
    for run, jobs in records:
        audit = Audit(tmp_path, lambda _: _page(jobs))
        monkeypatch.setattr("tools.main_checks.api", lambda _: json.loads(_page(jobs)))
        assert main_jobs(run) == jobs
        commits = [run["head_sha"]]
        (timing,) = queue([run], commits, audit.jobs)
        status = next(history(commits, [run], main_jobs))[2]
        integration = first_integration(commits, [run], main_jobs)
        assert not audit.errors
        if run["conclusion"] == "cancelled":
            assert status == "cancelled" and integration is None and not timing["verified_by"]
        else:
            assert (status == "verified") == bool(timing["verified_by"]) == (run["conclusion"] == "success")
            for job in jobs:
                if job["name"] in REQUIRED:
                    assert integration["checks"][job["name"]] == {"url": job["html_url"], "status": job["conclusion"]}


def test_main_denies_incomplete_or_ambiguous_pages(monkeypatch):
    run, jobs, _ = json.loads((CI / "live-51378869830.json").read_bytes())
    assert len(jobs) == 1
    for page in (
        None,
        jobs,
        {"total_count": 1},
        {"jobs": jobs},
        {"total_count": True, "jobs": jobs},
        {"total_count": 1.0, "jobs": jobs},
        {"total_count": 2, "jobs": jobs},
        {"total_count": 1, "jobs": jobs[0]},
    ):
        monkeypatch.setattr("tools.main_checks.api", lambda _: page)
        assert main_jobs(run) == []
    monkeypatch.setattr("tools.main_checks.api", lambda _: json.loads(_page(jobs)))
    assert main_jobs(run) == jobs


def test_conflicting_outcomes_for_one_attempt_are_never_verified():
    records = json.loads(Path(__file__).with_name("main_attempts.json").read_text())
    run, jobs = records[1]
    conflicting = dict(run, conclusion=records[0][0]["conclusion"])
    commits = [run["head_sha"]]
    for runs in ([run, conflicting], [conflicting, run]):
        assert next(history(commits, runs, lambda _: jobs))[2] != "verified"
        assert first_integration(commits, runs, lambda _: jobs) is None
        assert not queue(runs, commits, lambda _: jobs)


def test_failed_then_cancelled_rerun_has_distinct_job_pages(tmp_path):
    # GitHub Actions runs/30357513488/attempts/{1,2} and their /jobs, projected to report fields.
    first, retry = json.loads((CI / "retry-30357513488.json").read_bytes())
    assert first[0]["id"] == retry[0]["id"] and first[0]["head_sha"] == retry[0]["head_sha"]
    assert first[0]["conclusion"] == "failure" and retry[0]["conclusion"] == "cancelled"
    stale = Audit(tmp_path, lambda _: _page(first[1]))
    assert stale.jobs(retry[0]) == [] and stale.errors and not list(tmp_path.rglob("*.json"))
    for run, jobs in (first, retry):
        audit = Audit(tmp_path, lambda _: _page(jobs))
        assert audit.jobs(run) == jobs and not audit.errors
    offline = Audit(tmp_path, lambda _: pytest.fail("expected a cached attempt"))
    assert offline.jobs(first[0]) == first[1]
    assert offline.jobs(retry[0]) == retry[1]
    for runs in ([first[0], retry[0]], [retry[0], first[0]]):
        commits = [retry[0]["head_sha"]]
        (row,) = queue(runs, commits, offline.jobs)
        assert row["verified_by"] is None and row["workflow_start_seconds"] is None
        assert next(history(commits, runs, offline.jobs))[2] == "cancelled"
        assert first_integration(commits, runs, offline.jobs) is None


@pytest.mark.parametrize("field", ["run_id", "run_attempt", "head_sha"])
def test_missing_job_identity_never_verifies_or_caches(field, tmp_path):
    run, jobs = json.loads(Path(__file__).with_name("main_attempts.json").read_text())[1]
    del jobs[0][field]
    commits = [run["head_sha"]]
    assert next(history(commits, [run], lambda _: jobs))[2] != "verified"
    assert first_integration(commits, [run], lambda _: jobs) is None
    (row,) = queue([run], commits, lambda _: jobs)
    assert row["verified_by"] is None and set(row["missing_jobs"]) == REQUIRED
    audit = Audit(tmp_path, lambda _: _page(jobs))
    assert audit.jobs(run) == [] and audit.errors and not list(tmp_path.rglob("*.json"))

    run, jobs, _ = json.loads((CI / "live-51378869830.json").read_bytes())
    del jobs[0][field]
    assert scheduled_result(run, jobs)["torvik"] == "unverified"
    assert scheduled_exports(run, jobs, jobs) is None
    live = live_report(run, jobs, {})
    assert live["torvik"] == "unverified" and live["job_seconds"] is None and not live["recovered"]

    run, jobs, reports, registry = json.loads((CI / "quality-51367127801.json").read_bytes())
    del jobs[0][field]
    nightly = audit_nightly(run, jobs, reports, registry, 12)
    assert not nightly["recovered"] and len(nightly["unverified_jobs"]) == 12
    (matrix,) = coverage({run["id"]: run}, reports, lambda _: jobs)
    assert matrix["missing"] is None


@pytest.mark.parametrize("field", ["id", "run_attempt", "head_sha"])
def test_incomplete_run_cannot_supply_a_cache_key_or_verified_pair(field, tmp_path):
    run, jobs = json.loads(Path(__file__).with_name("main_attempts.json").read_text())[1]
    commits = [run["head_sha"]]
    del run[field]
    audit = Audit(tmp_path, lambda _: pytest.fail("incomplete run"))
    assert audit.jobs(run) == [] and audit.errors and not list(tmp_path.rglob("*.json"))
    assert next(history(commits, [run], lambda _: jobs))[2] != "verified"
    assert first_integration(commits, [run], lambda _: jobs) is None


def test_resume_preserves_only_completed_attempts(tmp_path, monkeypatch):
    records = json.loads(Path(__file__).with_name("main_attempts.json").read_text())
    runs = [run for run, _ in records]
    commits = [run["head_sha"] for run in runs]
    data = {str(run["id"]): jobs for run, jobs in records}
    calls = []

    def request(path):
        run_id = path.split("/")[1]
        calls.append(run_id)
        if run_id == str(runs[1]["id"]) and calls.count(run_id) <= 3:
            raise subprocess.TimeoutExpired("gh", 45)
        return json.dumps({"total_count": len(data[run_id]), "jobs": data[run_id]}).encode()

    monkeypatch.setattr("tools.weekly_checks.time.sleep", lambda _: None)
    first = Audit(tmp_path, request)
    partial = queue(runs, commits, first.jobs)
    assert len(first.errors) == 1 and partial[1]["verified_by"] is None
    resumed = Audit(tmp_path, request)
    assert queue(runs, commits, resumed.jobs) == queue(runs, commits, lambda r: data[str(r["id"])])
    assert not resumed.errors and len(calls) == 6
    resumed.jobs(dict(runs[1], run_attempt=2))
    resumed.jobs(dict(runs[1], status="in_progress"))
    assert len(calls) == 8
    for page in tmp_path.rglob(f"{commits[1]}-1.json"):
        page.write_text("broken")
    assert resumed.jobs(runs[1]) == records[1][1]
    assert len(calls) == 9


def test_incomplete_or_misbound_job_page_is_not_cached(tmp_path):
    run, jobs = json.loads(Path(__file__).with_name("main_attempts.json").read_text())[1]
    for response in (
        {"jobs": []},
        {"total_count": -1, "jobs": []},
        *(
            {"total_count": len(jobs), "jobs": [{k: v for k, v in job.items() if k != key} for job in jobs]}
            for key in ("run_id", "run_attempt")
        ),
        {"total_count": len(jobs) + 1, "jobs": jobs},
        {"total_count": len(jobs), "jobs": [dict(job, run_attempt=2) for job in jobs]},
        {"total_count": len(jobs), "jobs": [dict(job, run_attempt=True) for job in jobs]},
        {"total_count": len(jobs), "jobs": [dict(job, run_id=0) for job in jobs]},
        {"total_count": len(jobs), "jobs": [dict(job, completed_at=None) for job in jobs]},
    ):
        audit = Audit(tmp_path, lambda _: json.dumps(response).encode())
        assert audit.jobs(run) == [] and audit.errors
        assert not list(tmp_path.rglob("*.json"))


def test_cache_errors_preserve_complete_responses(tmp_path, monkeypatch):
    run, jobs = json.loads(Path(__file__).with_name("main_attempts.json").read_text())[1]
    raw = json.dumps({"jobs": jobs, "total_count": len(jobs)}).encode()
    audit = Audit(tmp_path, lambda _: raw)

    def deny(*args):
        raise PermissionError("locked")

    monkeypatch.setattr(Path, "read_bytes", deny)
    monkeypatch.setattr(Path, "replace", deny)
    assert audit.jobs(run) == jobs and audit.cache_warnings and not audit.errors
    assert not [p for p in tmp_path.rglob("*") if p.is_file()]


def test_a_second_job_name_cannot_reuse_the_same_job_id():
    run, jobs = json.loads((CI / "main-2203-2205.json").read_bytes())[0]
    from tools.main_checks import attempt_jobs

    assert attempt_jobs(run, jobs) == jobs
    jobs[-1]["id"] = jobs[0]["id"]
    assert not attempt_jobs(run, jobs)


def test_workflow_api_rejects_lists_instead_of_run_objects(monkeypatch):
    from tools.main_checks import api

    monkeypatch.setattr(subprocess, "check_output", lambda *_: (CI / "main-2203-2205.json").read_bytes())
    with pytest.raises(ValueError, match="response object"):
        api("actions/workflows/tests.yml/runs")
