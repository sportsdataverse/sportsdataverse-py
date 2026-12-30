import pytest

from tools.torvik_status import scheduled_result


def test_raw_outcome_is_distinct_from_suite_and_dispatch():
    # Run 51109424080 predates the dedicated step. The job alone proves no ZIP result.
    run = dict(
        id=51109424080,
        event="schedule",
        head_branch="main",
        head_sha="e1600fd73c1705e67c306522d1a9a13a5244177c",
        conclusion="failure",
        run_attempt=1,
        created_at="2026-12-22T16:26:59Z",
    )
    job = dict(head_sha=run["head_sha"], run_id=51109424080, run_attempt=1, steps=[])
    assert scheduled_result(run, [job])["torvik"] == "unverified"
    for result in ("failed", "passed"):
        job["steps"] = [dict(name=f"Torvik ZIP {result} coverage", conclusion="success")]
        assert scheduled_result(run, [job])["torvik"] == result
        assert scheduled_result(run, [dict(job, head_sha="other")])["torvik"] == "unverified"
    with pytest.raises(ValueError):
        scheduled_result(dict(run, event="workflow_dispatch"), [job])
    with pytest.raises(ValueError):
        scheduled_result(dict(run, path=".github/workflows/quality.yml"), [job])
