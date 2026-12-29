"""Real step conclusions and last notebook log line from Actions run 51378869830."""

import hashlib
import io
import subprocess
import sys
import json
import zipfile
from pathlib import Path

import pytest

from tools.live_status import _job_evidence, live_report, notebook_summary


def _log(last_line):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as stream:
        stream.writestr("pytest-notebooks.log", last_line)
    return buffer.getvalue()


def test_continue_on_error_cannot_hide_a_notebook_failure():
    run, jobs, last_line = json.loads((Path(__file__).parents[1] / "fixtures/ci/live-51378869830.json").read_bytes())
    assert next(s for s in jobs[0]["steps"] if "nbmake" in s["name"])["conclusion"] == "success"
    notebook = notebook_summary(_log(last_line))
    assert notebook == {"counts": {"failed": 1, "passed": 31}, "seconds": 1014.78, "passed": False}
    result = live_report(run, jobs, notebook)
    assert result["torvik"] == "passed" and result["live"] == "failure"
    assert result["mlb_job"] is None
    assert result["live_job"]["attempt"] == run["run_attempt"]
    assert not result["includes_wbb_export_repair"]
    assert result["job_seconds"] == 10902 and not result["recovered"]
    assert live_report(dict(run, run_attempt=2), jobs, notebook)["torvik"] == "unverified"
    with pytest.raises(ValueError, match="summary"):
        notebook_summary(_log(last_line.split(" in ")[0]))


def test_complete_notebook_collection_required(monkeypatch):
    # Scheduled run 51620738076. Fewer tests must not clear the incident.
    result = notebook_summary(_log("32 passed in 804.37s (0:13:24)"))
    assert result["passed"]
    monkeypatch.setattr("tools.live_status.MIN_NOTEBOOKS", 33)
    assert not notebook_summary(_log("32 passed in 804.37s (0:13:24)"))["passed"]


def test_both_schedules_run_a_separate_wbb_check():
    from pathlib import Path
    import yaml
    from tools.weekly_checks import wbb_export_status

    workflows = Path(__file__).resolve().parents[2] / ".github/workflows"
    assert wbb_export_status([]) is None
    for path in ("live-tests-cron.yml", "quality.yml"):
        jobs = yaml.safe_load((workflows / path).read_bytes())["jobs"]
        assert "needs" not in jobs["wbb"]
        assert jobs["wbb"]["permissions"] == {"contents": "read"}
        assert "schedule" in jobs["wbb"]["if"]
        assert any("wbb" in job.get("needs", []) for job in jobs.values())
        (step,) = [
            s for job in jobs.values() for s in job.get("steps", []) if s.get("name") == "Verify WBB export surface"
        ]
        assert "!cancelled()" in step["if"] and "schedule" in step["if"]
        assert "tests/wbb/test_exports.py::test_wbb_exposes_only_declared_imports" in step["run"]
        assert "set -o pipefail" in step["run"] and "1 passed" in step["run"]
        for status in ("success", "failure", "skipped"):
            observed = dict(step, conclusion=status)
            job = {"steps": [observed]}
            assert wbb_export_status([job]) == status
            assert wbb_export_status([job, job]) is None
            assert wbb_export_status([{"steps": [observed, observed]}]) is None


def test_standalone_exports_need_the_matching_job_and_step():
    from tools.weekly_checks import scheduled_exports

    run, jobs, _ = json.loads((Path(__file__).parents[1] / "fixtures/ci/live-51378869830.json").read_bytes())
    job = dict(
        jobs[0],
        name="WBB export contract",
        conclusion="success",
        steps=[{"name": "Verify WBB export surface", "conclusion": "success"}],
    )
    assert scheduled_exports(run, [job], jobs) == "success"
    assert scheduled_exports(run, [job, job], jobs) is None
    assert scheduled_exports(run, [dict(job, run_attempt=run["run_attempt"] + 1)], jobs) is None
    assert scheduled_exports(run, [dict(job, steps=[])], jobs) is None
    assert scheduled_exports(run, [dict(job, conclusion="cancelled")], jobs) == "cancelled"


def test_job_evidence_rejects_ambiguous_or_missing_test_results():
    run, jobs, _ = json.loads((Path(__file__).parents[1] / "fixtures/ci/live-51378869830.json").read_bytes())
    step = "Run remaining live tests"
    evidence = _job_evidence(jobs, step)
    assert evidence["job"] == evidence["step"] == "failure"
    assert evidence["attempt"] == run["run_attempt"]
    assert _job_evidence(jobs + jobs, step) is None
    assert _job_evidence(jobs, "Run MLB live tests")["step"] is None
    assert _job_evidence([dict(jobs[0], steps=jobs[0]["steps"] * 2)], step)["step"] is None


def test_optional_inventory_cannot_label_provider_drift():
    import yaml
    from tools.live_status import _delivery

    workflow = Path(__file__).parents[2] / ".github/workflows/live-tests-cron.yml"
    jobs = yaml.safe_load(workflow.read_bytes())["jobs"]
    for job, lane in (("live", "other"), ("mlb", "mlb")):
        upload, notice = [
            s
            for s in jobs[job]["steps"]
            if s.get("id") == "inventory" or s.get("name") == f"Report missing {lane} inventory"
        ]
        assert upload["continue-on-error"] is True and "steps.inventory.outcome" in notice["if"]
        steps = [dict(upload, conclusion="success"), dict(notice, conclusion="skipped")]
        assert _delivery([{"steps": steps}], lane) == "success"
        steps[-1]["conclusion"] = "success"
        assert _delivery([{"steps": steps}], lane) == "failure"
        assert _delivery([], lane) is None


def test_downloaded_partition_receipts_require_the_exact_attempt(request):
    from tools.live_inventory import Inventory
    from tools.live_status import inventory_result, notebook_result
    from tools.weekly_checks import Audit

    run, _, line = json.loads((Path(__file__).parents[1] / "fixtures/ci/live-51378869830.json").read_bytes())
    run = dict(run, run_attempt=2, status="completed")
    files, objects = [], {}

    def upload(name, data):
        key = len(files) + 1
        files.append(
            dict(
                name=name, id=key, expired=False, workflow_run=run, digest="sha256:" + hashlib.sha256(data).hexdigest()
            )
        )
        objects[f"artifacts/{key}/zip"] = data

    audit = Audit(request=objects.__getitem__)
    upload("pytest-notebooks-log", _log(line))
    assert "unverified" in notebook_result(run, audit, files)
    upload(f"pytest-notebooks-log-{run['id']}-2", _log(line))
    assert notebook_result(run, audit, files)["counts"]["failed"] == 1

    cases = {
        "mlb": Inventory.identity(
            "tests/mlb/test_mlb_run_values_oracle.py::test_count_strike_run_value_sane_vs_real_capture"
        ),
        "other": Inventory.identity(request.node.nodeid),
    }
    for lane in ("mlb", "other", "reference"):
        # Preserve the actual node IDs. An unexecuted selection must never certify success.
        data = dict(
            lane=lane,
            run=str(run["id"]),
            revision=run["head_sha"],
            attempt="2",
            exit_code=0,
            tests=dict.fromkeys(cases.values() if lane == "reference" else [cases[lane]], "not_run"),
        )
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as archive:
            archive.writestr(f"inventory-{lane}.json", json.dumps(data))
        upload(f"inventory-{lane}-{run['id']}-2", buf.getvalue())
    result = inventory_result(run, audit, files)
    assert result["reference_checked"] and not result["both_partitions_succeeded"]
    assert "unverified" in inventory_result(run, audit, files[:-1])
    assert "duplicate" in inventory_result(run, audit, files + files[-1:])["unverified"]
    files[-1]["digest"] = files[0]["digest"]
    assert "digest" in inventory_result(run, audit, files)["unverified"]


def test_preclosure_rejects_retries():
    from tools import live_status
    from tools.weekly_checks import Audit

    run, _, _ = json.loads((Path(__file__).parents[1] / "fixtures/ci/live-51378869830.json").read_bytes())
    with pytest.raises(ValueError, match="first attempt"):
        live_status.check_delivery(dict(run, run_attempt=2), Audit())


@pytest.mark.parametrize("fault", [None, "mlb", "other", "reference", "notebooks", "stale", "all_skipped"])
def test_delivery_cli_on_captured_split(monkeypatch, capsys, fault):
    """Replay Actions reads through the actual delivery entry point, without write access.

    Local pytest selections at ede2a9c6119 used the run number as a namespace:
    tests/mlb/test_mlb_run_values_oracle.py and this file's first test, then
    both selectors with --collect-only. Only the notebook summary comes from
    the actual run (artifact 17985438818). This does not attest to recovery.
    """
    from tools import live_status

    data = json.loads((Path(__file__).parents[1] / "fixtures/ci/split-delivery.json").read_bytes())
    reference = data["reference"]
    rid = int(reference["run"])
    owner = {"id": rid, "head_sha": reference["revision"]}
    monkeypatch.setenv("GITHUB_RUN_ID", str(rid))
    monkeypatch.setenv("GITHUB_RUN_ATTEMPT", reference["attempt"])
    monkeypatch.setenv("GITHUB_SHA", owner["head_sha"])
    monkeypatch.setattr(sys, "argv", ["tools.live_status", "--check-delivery"])
    if fault == "stale":
        data["other"]["revision"] = "75ee68429154b4bab4d33968dc07fb8344a871cb"
    if fault == "all_skipped":
        data["mlb"]["tests"] = dict.fromkeys(data["mlb"]["tests"], "skipped")

    files = []
    responses = {}
    for key, lane in enumerate(("mlb", "other", "reference", "notebooks"), start=1):
        if lane == fault:
            continue
        if lane == "notebooks":
            stem = "pytest-notebooks-log"
            blob = _log(data["notebook_summary"])
        else:
            stem = f"inventory-{lane}"
            buf = io.BytesIO()
            with zipfile.ZipFile(buf, "w") as archive:
                archive.writestr(stem + ".json", json.dumps(data[lane]))
            blob = buf.getvalue()
        files.append(
            dict(
                name=f"{stem}-{rid}-1",
                id=key,
                expired=False,
                workflow_run=owner,
                digest="sha256:" + hashlib.sha256(blob).hexdigest(),
            )
        )
        responses[f"artifacts/{key}/zip"] = blob
    responses[f"runs/{rid}/artifacts?per_page=100&page=1"] = json.dumps({"artifacts": files}).encode()

    def read_only(command, **kwargs):
        assert command[:2] == ["gh", "api"] and len(command) == 3
        return responses[command[2].removeprefix("repos/{owner}/{repo}/actions/")]

    monkeypatch.setattr(subprocess, "check_output", read_only)
    assert live_status.main() == int(fault is not None)
    result = json.loads(capsys.readouterr().out)
    assert result["verified"] is (fault is None)
    if fault is None:
        assert len(result["inventory"]["receipts"]) == 3 and result["notebook"]["passed"]
