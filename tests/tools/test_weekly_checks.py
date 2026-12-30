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
    assert passed["exact_verified"] and not failed["exact_verified"]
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


def test_shard_gaps_are_independent_of_completed_job_status():
    from tools.weekly_checks import coverage

    run = dict(
        id=51094958459,
        head_sha="9bad248a661cdb8f38467586870fdb3e36732fa5",
        event="schedule",
        run_attempt=1,
        conclusion="failure",
    )
    jobs = [
        dict(name=f"mutation registry ({i}/12)", run_id=51094958459, run_attempt=1, head_sha=run["head_sha"])
        for i in range(1, 13)
    ]
    report = dict(run, artifact="mutation-nightly-0-1")
    rows = [{"status": status} for status in ("timeout", "survived", "invalid", "untested", "killed", "skipped")]
    (row,) = coverage({run["id"]: run}, [(report, rows)], lambda _: jobs)
    assert len(row["missing"]) == 11 and "mutation-nightly-11-1" in row["missing"]
    assert row["results"][report["artifact"]] == {entry["status"]: 1 for entry in rows}
    for changed in (dict(report, run_attempt=2), dict(report, run_attempt=True), dict(report, head_sha="")):
        (stale,) = coverage({run["id"]: run}, [(changed, rows)], lambda _: jobs)
        assert not stale["results"] and len(stale["missing"]) == 12
    (duplicate,) = coverage({run["id"]: run}, [(report, rows)] * 2, lambda _: jobs)
    assert not duplicate["reported_checkouts"] and len(duplicate["missing"]) == 12
    (unknown,) = coverage({run["id"]: run}, [], lambda _: [])
    assert unknown["missing"] is None


def test_only_a_later_compatible_kill_resolves_the_original():
    row = {"id": "rule", "definition": "a", "status": "untested"}
    pr = dict(id=1, event="pull_request", head_sha="pr", created_at="2026-12-20")
    nightly = dict(id=2, event="schedule", head_sha="descendant", created_at="2026-12-21")
    reports = [(pr, [row]), (nightly, [dict(row, status="timeout")])]
    assert reconcile(reports, lambda *_: True)[0]["outcome"] == "timeout"
    reports.append((dict(nightly, id=3, created_at="2026-12-22"), [dict(row, status="killed")]))
    assert reconcile(reports, lambda *_: True)[0]["nightly"] == 3
    assert "outcome" not in reconcile(reports, lambda *_: False)[0]


def test_artifact_statuses_and_empty_selection_include_checkout(tmp_path):
    path = tmp_path / "out.json"
    checkout = "04f8188095f7e4e4fd30a7f4dc06868fd8d5f941"
    write_outcomes(path, [], [], checkout=checkout)
    assert json.loads(path.read_text()) == {"checkout": checkout, "rows": []}
    a, b = {"id": "A"}, {"id": "B"}
    write_outcomes(
        path,
        [a, b],
        [(a, {"status": "error", "rc": None, "seconds": 30.1234}, ""), (b, {"status": "error", "rc": 1}, "")],
        checkout=checkout,
    )
    rows = json.loads(path.read_text())["rows"]
    assert [r["status"] for r in rows] == ["timeout", "invalid"]
    assert rows[0]["seconds"] == 30.123 and "seconds" not in rows[1]


def test_push_chain_does_not_inherit_another_revisions_test_result():
    records = json.loads((Path(__file__).parents[1] / "fixtures/ci/main-2203-2205.json").read_bytes())
    commits = [r["head_sha"] for r, _ in records]
    jobs = {r["id"]: j for r, j in records}
    current, cancelled, failed = queue([r for r, _ in records], commits, lambda r: jobs[r["id"]])
    assert current["previous_push_run"] == cancelled["run"] == 52205467112
    assert cancelled["previous_push_run"] == failed["run"] == 52201760298
    assert cancelled["next_push_run"] == current["run"] == 52210075167
    assert current["first_job_seconds"] == 1358
    assert failed["job_seconds"]["pytest (offline, parallel)"] == 4402
    assert not cancelled["job_seconds"] and cancelled["status"] == "cancelled"
    assert all(not row["exact_verified"] and row["verified_by"] is None for row in (current, cancelled, failed))


def test_pending_push_has_age_and_no_inherited_duration():
    from datetime import datetime, timezone

    records = json.loads((Path(__file__).parents[1] / "fixtures/ci/main-2203-2205.json").read_bytes())
    run = records[0][0]
    # State observed before jobs started, on the preceding assessment of the same push.
    pending = dict(run, status="pending", conclusion=None, updated_at="2026-12-28T02:31:14Z")
    (row,) = queue(
        [pending], [run["head_sha"]], lambda _: [], observed_at=datetime(2026, 12, 28, 2, 50, 35, tzinfo=timezone.utc)
    )
    assert row["pending_seconds"] == 1162 and row["first_job_seconds"] is None
    assert row["verified_by"] is None and not row["job_seconds"]


def test_only_report_unobserved_revisions_between_observed_heads():
    from tools.weekly_checks import receipt_gaps

    records = json.loads((Path(__file__).parents[1] / "fixtures/ci/main-2203-2205.json").read_bytes())
    runs = [r for r, _ in records]
    commits = [r["head_sha"] for r in runs]
    assert not receipt_gaps(commits, runs)  # cancellation is still an observed receipt
    assert receipt_gaps(commits, [runs[-1], runs[0]]) == [commits[1]]
    assert not receipt_gaps(commits, runs[1:])
    assert not receipt_gaps(commits, runs[:1])
    assert not receipt_gaps(commits, [])


def test_scheduled_coverage_series_uses_job_and_file_counts_from_each_revision(monkeypatch):
    from tools import weekly_checks

    # Verified coverage-scoreboard-1 artifacts for the Dec 27 and 28 main schedules.
    rows = [
        (52126216455, "19cd0973882fe07ad8503eab2823ccc18687a8b7", "2026-12-27T14:56:10Z", 1510, 220116, 94.52),
        (52356356824, "27f962545e8ecc9cee0a0d27644937405d6d759e", "2026-12-28T18:17:43Z", 1516, 222626, 94.57),
        (52559225229, "fe8db25179d06e3cb7ada1a3fbcc27157eade134", "2026-12-29T16:03:42Z", None, None, None),
    ]
    runs = [
        dict(
            id=rid,
            head_sha=sha,
            created_at=stamp,
            run_attempt=1,
            path=".github/workflows/quality.yml",
            head_branch="main",
            event="schedule",
        )
        for rid, sha, stamp, *_ in rows
    ]
    reports = {
        rid: dict(files=files, statements=statements, handwritten_percent=pct)
        for rid, _, _, files, statements, pct in rows
        if files
    }

    def jobs(run):
        status = "success" if run["id"] in reports else "failure"
        return [
            dict(
                run_id=run["id"],
                run_attempt=1,
                head_sha=run["head_sha"],
                name="coverage delta (offline suite)",
                conclusion=status,
                steps=[
                    dict(
                        name="coverage delta (no metric may get worse than the base branch's baseline)",
                        conclusion=status,
                    )
                ],
            )
        ]

    audit = weekly_checks.Audit()
    monkeypatch.setattr(audit, "jobs", jobs)
    monkeypatch.setattr(weekly_checks, "pages", lambda *_: [])
    monkeypatch.setattr(weekly_checks, "coverage_receipt", lambda run, *_: reports[run["id"]])
    first, second, failed = weekly_checks.scheduled_coverage(reversed(runs), audit)
    assert "change" not in first and "unverified" in failed and "change" not in failed
    assert second["change"] == dict(
        from_run=rows[0][0], from_revision=rows[0][1], files=6, statements=2510, handwritten_points=0.05
    )
