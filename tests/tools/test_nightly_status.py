"""One actual row per shard in Actions run 51367127801, including the UAB survivor."""

import json
from pathlib import Path

from tools.nightly_status import audit_nightly, changed_failures


def _capture():
    return json.loads((Path(__file__).parents[1] / "fixtures/ci/quality-51367127801.json").read_bytes())


def test_scheduled_failure_and_shard_identity():
    run, jobs, reports, registry = _capture()
    result = audit_nightly(run, jobs, reports, registry)
    assert not result["includes_wbb_export_repair"]
    assert not result["recovered"] and not result["coverage_passed"]
    assert result["uab"] == "survived"
    assert result["not_killed"] == {"cfb-fumble-teams-kicker": "survived"}
    assert result["unverified_jobs"] == ["mutation registry (2/12)"]
    assert not result["missing_artifacts"] and not result["missing_cases"] and not result["problems"]
    del reports[1]
    missing = audit_nightly(run, jobs, reports, registry)
    assert missing["missing_cases"] == ["cfb-fumble-teams-kicker"]
    assert missing["missing_artifacts"] == ["mutation-nightly-1-1"]
    assert missing["uab"] is None and not missing["not_killed"]


def test_duplicate_misassigned_and_unlabelled_evidence_is_rejected():
    run, jobs, reports, registry = _capture()
    reports[0][1], reports[1][1] = reports[1][1], reports[0][1]
    reports[2][0]["checkout"] = None
    reports.append(reports[-1])
    result = audit_nightly(run, jobs, reports, registry)
    assert len(result["problems"]) == 4
    assert len(result["missing_cases"]) == 3
    assert not result["recovered"]


def test_selector_changes_do_not_rewrite_the_historical_result():
    run, jobs, reports, registry = _capture()
    result = audit_nightly(run, jobs, reports, registry)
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
    result = audit_nightly(run, jobs, reports, registry)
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
    result = audit_nightly(run, jobs, reports, registry)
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
    result = audit_nightly(run, jobs, reports, registry)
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
    assert passed["name"] in audit_nightly(run, jobs, reports, registry)["unverified_jobs"]
