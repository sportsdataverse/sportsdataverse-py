import json
import subprocess
from pathlib import Path

from tools.weekly_checks import Audit, queue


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
        return json.dumps({"jobs": data[run_id]}).encode()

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
        {"total_count": len(jobs) + 1, "jobs": jobs},
        {"jobs": [dict(job, run_attempt=2) for job in jobs]},
        {"jobs": [dict(job, run_id=0) for job in jobs]},
        {"jobs": [dict(job, completed_at=None) for job in jobs]},
    ):
        audit = Audit(tmp_path, lambda _: json.dumps(response).encode())
        assert audit.jobs(run) == [] and audit.errors
        assert not list(tmp_path.rglob("*.json"))
