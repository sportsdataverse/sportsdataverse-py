"""One actual row per shard in Actions run 51367127801, including the UAB survivor."""

import json
from pathlib import Path

from tools.nightly_status import audit_nightly, changed_failures


def _capture():
    return json.loads((Path(__file__).parents[1] / "fixtures/ci/quality-51367127801.json").read_bytes())


def test_scheduled_failure_and_shard_identity():
    run, jobs, reports, registry = _capture()
    result = audit_nightly(run, jobs, reports, registry, 12)
    assert not result["includes_wbb_export_repair"]
    assert not result["recovered"] and not result["coverage_passed"]
    assert result["uab"] == "survived"
    assert result["not_killed"] == {"cfb-fumble-teams-kicker": "survived"}
    assert result["unverified_jobs"] == ["mutation registry (2/12)"]
    assert not result["missing_artifacts"] and not result["missing_cases"] and not result["problems"]
    del reports[1]
    missing = audit_nightly(run, jobs, reports, registry, 12)
    assert missing["missing_by_job"] == {"mutation registry (2/12)": 1}
    assert missing["missing_cases"] == ["cfb-fumble-teams-kicker"]
    assert missing["missing_artifacts"] == ["mutation-nightly-1-1"]
    assert missing["uab"] is None and not missing["not_killed"]


def test_duplicate_misassigned_and_unlabelled_evidence_is_rejected():
    run, jobs, reports, registry = _capture()
    reports[0][1], reports[1][1] = reports[1][1], reports[0][1]
    reports[2][0]["checkout"] = None
    reports.append(reports[-1])
    result = audit_nightly(run, jobs, reports, registry, 12)
    assert len(result["problems"]) == 4
    assert len(result["missing_cases"]) == 3
    assert not result["recovered"]


def test_selector_changes_do_not_rewrite_the_historical_result():
    run, jobs, reports, registry = _capture()
    result = audit_nightly(run, jobs, reports, registry, 12)
    assert changed_failures(result, registry, list(reversed(registry))) == {}
    survivors = [row for row in registry if row["id"] in result["not_killed"]]
    (survivor,) = survivors
    other = [row for row in registry if row not in survivors]
    key = survivor["id"]
    assert changed_failures(result, registry, other) == {key: "removed"}
    updated = dict(survivor, test=other[0]["test"])
    assert changed_failures(result, registry, [*other, updated]) == {key: "changed"}
    assert result["not_killed"] == {key: "survived"}


def test_local_registry_failure_does_not_erase_historical_evidence(monkeypatch, tmp_path):
    from tools import nightly_status

    run, jobs, reports, registry = _capture()
    result = audit_nightly(run, jobs, reports, registry, 12)
    original = dict(result)

    def invalid_registry(revision):
        assert revision == "HEAD"
        path = tmp_path / "empty.yaml"
        path.touch()
        return nightly_status.load_registry(path)

    monkeypatch.setattr(nightly_status, "registry_at", invalid_registry)
    comparison = nightly_status.compare_current(result, registry)
    assert comparison["changed_since_run"] is None
    assert "non-empty list" in comparison["comparison_unavailable"]
    assert result == original
    assert nightly_status.compare_current(dict(result, not_killed={}), registry)["changed_since_run"] is None


def test_follow_up_comparison_retains_scheduled_definitions(monkeypatch):
    from tools import nightly_status

    run, jobs, reports, registry = _capture()
    result = audit_nightly(run, jobs, reports, registry, 12)
    assert result["scheduled_cases"] == result["matched_cases"] == len(registry)
    assert set(result["follow_up"]) == set(nightly_status.FOLLOW_UP)
    monkeypatch.setattr(nightly_status, "registry_at", lambda revision: list(reversed(registry)))
    expected = {row["id"] for row in registry}.intersection(nightly_status.FOLLOW_UP)
    comparison = nightly_status.compare_current(result, registry)["same_follow_up_definitions"]
    assert {key for key, unchanged in comparison.items() if unchanged} == expected
    monkeypatch.setattr(
        nightly_status, "registry_at", lambda revision: [row for row in registry if row["id"] not in expected]
    )
    assert not any(nightly_status.compare_current(result, registry)["same_follow_up_definitions"].values())

    assert nightly_status.compare_current({"not_killed": {}}, registry) == {"changed_since_run": {}}


def test_a_previous_kill_does_not_cover_new_or_changed_definitions(monkeypatch):
    from tools import nightly_status

    run, jobs, reports, registry = _capture()
    result = audit_nightly(run, jobs, reports, registry, 12)
    killed = [r for r in registry if r["id"] not in result["not_killed"]]
    changed, new = killed[:2]
    current = [dict(r, test=new["test"]) if r is changed else r for r in reversed(registry)]
    monkeypatch.setattr(nightly_status, "registry_at", lambda revision: current)
    scheduled = [r for r in registry if r is not new]
    comparison = nightly_status.compare_current(result, scheduled)
    assert comparison["awaiting_scheduled_evidence"] == sorted([new["id"], changed["id"]])
    assert comparison["changed_since_run"] == {}
    assert nightly_status.compare_current(result, current)["awaiting_scheduled_evidence"] == []


def test_duplicate_failed_job_cannot_hide_behind_a_success():
    run, jobs, reports, registry = _capture()
    passed = next(j for j in jobs if j["name"].startswith("mutation registry") and j["conclusion"] == "success")
    jobs.append(dict(passed, conclusion="failure"))
    assert passed["name"] in audit_nightly(run, jobs, reports, registry, 12)["unverified_jobs"]


def test_a_wider_matrix_is_audited_at_its_own_width():
    """The shard count comes from the run's own workflow: a 14-shard run passes at 14 and fails at 12."""
    import hashlib

    run, jobs, _, registry = _capture()
    rows = [dict(registry[0], id=f"row-{i}") for i in range(28)]
    reports = [
        [
            {"artifact": f"mutation-nightly-{i}-1", "id": run["id"], "run_attempt": 1, "checkout": run["head_sha"]},
            [
                {
                    "id": row["id"],
                    "status": "killed",
                    "definition": hashlib.sha256(json.dumps(row, sort_keys=True, default=str).encode()).hexdigest(),
                }
                for row in rows[i::14]
            ],
        ]
        for i in range(14)
    ]
    shard = next(j for j in jobs if j["name"].startswith("mutation registry") and j["conclusion"] == "success")
    jobs = [dict(shard, name=f"mutation registry ({i + 1}/14)") for i in range(14)]
    wide = audit_nightly(run, jobs, reports, rows, 14)
    assert wide["matched_cases"] == 28
    assert not (wide["unverified_jobs"] or wide["missing_artifacts"] or wide["missing_cases"] or wide["problems"])
    narrow = audit_nightly(run, jobs, reports, rows, 12)
    assert narrow["unverified_jobs"] and narrow["problems"]


def test_the_shard_count_is_read_from_the_workflow_at_the_revision(monkeypatch):
    from tools import nightly_status

    workflow = (Path(__file__).parents[2] / ".github/workflows/quality.yml").read_bytes()
    asked = []
    monkeypatch.setattr(nightly_status.subprocess, "check_output", lambda command: asked.append(command) or workflow)
    count = nightly_status.shards_at("abc123")
    assert asked == [["git", "show", "abc123:.github/workflows/quality.yml"]]
    assert f"shard: {list(range(1, count + 1))}".encode() in workflow


def test_coverage_requires_consistent_raw_totals_and_a_verified_archive():
    import hashlib
    import io
    import zipfile

    from tools.nightly_status import coverage_receipt
    from tools.weekly_checks import Audit

    # Projection of coverage-scoreboard-1, artifact 17987540686 on run 52126216455.
    run = dict(id=52126216455, run_attempt=1, head_sha="19cd0973882fe07ad8503eab2823ccc18687a8b7")
    totals = dict(covered_lines=205463, missing_lines=14653, num_statements=220116)
    board = {"metrics": {"coverage_handwritten_percent": {"value": 94.52}}}

    def receipt(summary):
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as archive:
            archive.writestr("scoreboard-ci.json", json.dumps(board))
            archive.writestr(
                "coverage.json", json.dumps(dict(totals=totals, files={"aggregate": {"summary": summary}}))
            )
        item = dict(
            name="coverage-scoreboard-1",
            id=17987540686,
            expired=False,
            workflow_run=run,
            digest="sha256:" + hashlib.sha256(buf.getvalue()).hexdigest(),
        )
        audit = Audit(request=lambda _: buf.getvalue())
        assert "unverified" in coverage_receipt(dict(run, run_attempt=2), audit, [item])
        return coverage_receipt(run, audit, [item])

    assert receipt(totals)["handwritten_percent"] == 94.52
    assert "unverified" in receipt(dict(totals, covered_lines=True))
    assert "unverified" in receipt(dict(totals, covered_lines=205462, missing_lines=14654))


def test_cancelled_progress_is_not_a_mutation_result(monkeypatch):
    """Two final observations and the next scheduled case from job 161182273863."""
    from tools import nightly_status

    lines = (
        b"2026-12-27T15:41:12.4634227Z KILLED    epa-two-point-try-attempt-fails            lane-A-pr3-r5    9.0s rc=1  [OK]\n"
        b"2026-12-27T15:41:23.9569547Z KILLED    two-for-one-split-diff-oversampled         ACC-2026-0354   11.5s rc=1  [OK]\n"
        b"2026-12-27T15:41:32.4607800Z ##[error]The operation was canceled.\n"
    )
    keys = ["epa-two-point-try-attempt-fails", "two-for-one-split-diff-oversampled", "fd-distance-zero-derived"]
    progress = nightly_status._progress(lines, keys)
    assert progress["logged_seconds"] == {keys[0]: 9, keys[1]: 11.5}
    assert progress["unobserved"] == keys[2:]
    assert "unverified" in nightly_status._progress(lines + lines, keys)

    run, jobs, reports, registry = _capture()
    reports.pop(1)
    for _, rows in reports:
        rows[0]["seconds"] = 9.0
    result = audit_nightly(run, jobs, reports, registry, 12)
    original = json.dumps(result)
    assert (
        "unverified" in nightly_status.timing_diagnostics(run, jobs, registry, 12, result)["mutation registry (2/12)"]
    )
    next(job for job in jobs if job["name"] == "mutation registry (2/12)")["id"] = 158702144986
    requests = []

    def logs(argv, **kwargs):
        requests.append(argv)
        return lines

    monkeypatch.setattr(nightly_status.subprocess, "check_output", logs)
    # These lines belong to a different selection. Reject them even as progress.
    diagnostics = nightly_status.timing_diagnostics(run, jobs, registry, 12, result)
    assert len(requests) == 1
    assert diagnostics["mutation registry (1/12)"]["source"] == "archive"
    assert diagnostics["mutation registry (2/12)"]["unverified"] == "unexpected case sequence"
    assert original == json.dumps(result)
    assert not result["recovered"] and result["missing_cases"] == ["cfb-fumble-teams-kicker"]

    # A partial archive always wins over the less precise log. Loss of
    # log access must not discard an archived timing.
    subset = [{"id": key} for key in keys]
    first = dict(jobs[0], name="mutation registry (1/1)", id=161182273863)
    detail = dict(case_seconds={keys[0]: 9.043}, missing_cases=keys[1:])
    mixed = nightly_status.timing_diagnostics(run, [first], subset, 1, detail)[first["name"]]
    assert mixed["source"] == "archive and job log"
    assert mixed["case_seconds"] == {keys[0]: 9.043, keys[1]: 11.5}
    assert mixed["from_log"] == [keys[1]]
    assert mixed["unobserved"] == [keys[2]] and mixed["verified_outcomes"] == 1
    expired = nightly_status.timing_diagnostics(run, [], subset, 1, detail)[first["name"]]
    assert expired["case_seconds"] == detail["case_seconds"] and expired["unverified"]


def test_forecast_excludes_changed_definitions_and_preserves_partial_timings():
    from tools.nightly_status import forecast_shards

    _, _, _, registry = _capture()
    archived = json.loads((Path(__file__).parents[1] / "fixtures/ci/shard8-timing.json").read_bytes())
    # Reorder an actual subset to check that durations follow the definition, not the position.
    scheduled = archived["cases"]
    current = [scheduled[1], scheduled[0], registry[0]]
    source = archived["timing"]
    forecast = forecast_shards(scheduled, current, 2, {"shard": source})
    first, second = forecast["shards"]
    assert first["unknown"] == [registry[0]["id"]]
    assert second["observed_seconds"] == source["case_seconds"][scheduled[0]["id"]]
    assert second["lower_bound_seconds"] < second["observed_seconds"]
    current[1] = dict(current[1], finding="changed")
    changed = forecast_shards(scheduled, current, 2, {"shard": source})
    assert changed["shards"][1]["unknown"] == [scheduled[0]["id"]]
    assert changed["shards"][1]["observed_seconds"] == 0
    assert first["unknown_by_reason"]["added"] == [registry[0]["id"]]
    assert changed["shards"][1]["unknown_by_reason"]["changed"] == [scheduled[0]["id"]]
    assert not changed["shards"][1]["slowest_observed"]
    unmeasured = forecast_shards(scheduled, scheduled, 1, {})["shards"][0]
    assert unmeasured["unknown_by_reason"]["unmeasured"] == [case["id"] for case in scheduled]
    ranked = forecast_shards(scheduled, scheduled, 1, {"shard": source})["shards"][0]["slowest_observed"]
    assert [case["seconds"] for case in ranked] == sorted(source["case_seconds"].values(), reverse=True)[:5]
