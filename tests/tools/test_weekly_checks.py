import json
from pathlib import Path

from tools.run_mutants import write_outcomes
from tools.weekly_checks import queue, reconcile


def test_deferred_definition_and_later_nightly(tmp_path):
    path = tmp_path / "outcomes.json"
    a = {"id": "A", "snippet": "a"}
    b = {"id": "B", "snippet": "b"}
    write_outcomes(path, [a, b], [(a, {"status": "killed"}, "OK")])
    rows = json.loads(path.read_text())
    assert [row["status"] for row in rows] == ["killed", "untested"]
    pr = {"head_sha": "pr", "event": "pull_request", "id": 1, "created_at": "2026-01-01"}
    first = {"event": "schedule", "id": 2, "created_at": "2026-01-02", "head_sha": "nightly"}
    new = dict(pr, id=3, created_at="2026-01-03")
    killed = [dict(rows[1], status="killed")]
    pending = [(pr, rows), (first, [dict(killed[0], definition="changed")])]
    assert reconcile(pending) == [{"id": "B", "run": 1, "since": pr["created_at"], "head": "pr"}]
    checked = [(first, killed), (pr, rows)]
    assert "outcome" not in reconcile(checked, lambda *_: False)[0]
    result = reconcile([*checked, (new, rows)], lambda *_: True)
    assert result[0]["revision"] == "nightly"
    assert result[0]["outcome"] == "killed"
    assert result[1] == {"id": "B", "run": 3, "since": new["created_at"], "head": "pr"}
    # A newer unrelated change to the same row must stay outstanding.
    other = dict(pr, id=4, head_sha="other")
    result = reconcile([*checked, (other, rows)], lambda head, _: head == "pr")
    assert len(result) == 2 and "outcome" not in result[1]


def test_integration_times_from_github_actions():
    # Projected GitHub API run and attempt jobs for #1841, #1838 and #1835.
    records = json.loads(Path(__file__).with_name("main_attempts.json").read_text())
    runs = [run for run, _ in records]
    attempts = {run["id"]: jobs for run, jobs in records}
    commits = [run["head_sha"] for run in runs]
    cancelled, passed, failed = queue(runs, commits, lambda run: attempts[run["id"]])
    assert cancelled["verified_by"] is None and len(cancelled["missing_jobs"]) == 2
    assert passed["workflow_start_seconds"] == 0
    assert passed["first_job_seconds"] == 63
    assert passed["job_wait_seconds"]["pytest (offline, parallel)"] == 8
    assert passed["verification_seconds"] == 2180
    assert failed["status"] == "failure"
    assert failed["verified_by"] == passed["revision"]
    assert failed["verification_seconds"] == 5341
    assert queue(runs, [commits[-1]], lambda run: attempts[run["id"]])[-1]["verified_by"] is None


def test_queue_distinguishes_cancellation_from_retried_jobs():
    old = dict(
        id=10,
        run_attempt=1,
        head_sha="old",
        conclusion="cancelled",
        created_at="2026-01-01T10:00:00Z",
        run_started_at="2026-01-01T10:01:00Z",
    )
    newer = dict(old, id=11, run_attempt=2, head_sha="new")
    latest, previous = queue([old, newer], [], lambda _: [])
    assert latest["workflow_start_seconds"] is None and not latest["cancelled_with_newer_push"]
    assert previous["workflow_start_seconds"] == 60 and previous["cancelled_with_newer_push"]
