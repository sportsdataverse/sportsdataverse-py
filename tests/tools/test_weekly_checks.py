import json

from tools.run_mutants import write_outcomes
from tools.weekly_checks import queue, reconcile


def test_deferred_definition_and_later_nightly(tmp_path):
    path = tmp_path / "outcomes.json"
    a = {"id": "A", "snippet": "a"}
    b = {"id": "B", "snippet": "b"}
    write_outcomes(path, [a, b], [(a, {"status": "killed"}, "OK")])
    rows = json.loads(path.read_text())
    assert [row["status"] for row in rows] == ["killed", "untested"]
    pr = {"event": "pull_request", "id": 1, "created_at": "2026-01-01"}
    first = {"event": "schedule", "id": 2, "created_at": "2026-01-02", "head_sha": "nightly"}
    new = dict(pr, id=3, created_at="2026-01-03")
    killed = [dict(rows[1], status="killed")]
    pending = [(pr, rows), (first, [dict(killed[0], definition="changed")])]
    assert reconcile(pending) == [{"id": "B", "run": 1, "since": pr["created_at"]}]
    checked = [(first, killed), (pr, rows)]
    assert reconcile(checked)[0]["revision"] == "nightly"
    assert reconcile(checked)[0]["outcome"] == "killed"
    assert reconcile([*checked, (new, rows)]) == [{"id": "B", "run": 3, "since": new["created_at"]}]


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
    latest, previous = queue([old, newer])
    assert latest["queue_seconds"] is None and not latest["cancelled_with_newer_push"]
    assert previous["queue_seconds"] == 60 and previous["cancelled_with_newer_push"]
