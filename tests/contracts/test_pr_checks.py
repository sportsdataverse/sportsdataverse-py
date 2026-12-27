"""Replay the final PR rollups and quality log lines from sportsdataverse-py.

The JSON files retain the last commit from the GraphQL query in check_live,
the reviewed base/head and merge time from gh pr view, and the verifier command
printed by that commit's quality job. Only paths relevant to job selection are
needed here. The pending replay hides results completed after the merge.
"""

import json
from pathlib import Path

import pytest

from tools import merge_inputs
from tools.pr_checks import QUALITY as LINT_JOB, checked_jobs, required_jobs

FIXTURES = Path(__file__).parents[1] / "fixtures/ci"
PACKAGE = ["sportsdataverse/__init__.py"]
QUALITY = [".github/workflows/quality.yml"]


def capture(number):
    return json.loads((FIXTURES / f"pr-{number}.json").read_bytes())


def contexts(pr):
    return pr["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"]


def test_seven_leagues_were_blocked_both_at_merge_and_after_the_run():
    pr = capture(2095)
    paths = [*PACKAGE, "pyproject.toml"]
    with pytest.raises(ValueError, match="FAILURE") as exc:
        checked_jobs(pr, pr["headRefOid"], paths)
    for name in ("codegen --check", "codegen tests", "ruff + mypy"):
        assert f"{name} is FAILURE" in str(exc.value)
    for row in contexts(pr)["nodes"]:
        if row["completedAt"] > pr["mergedAt"]:
            row["conclusion"] = None
            row["status"] = "IN_PROGRESS" if row["startedAt"] <= pr["mergedAt"] else "QUEUED"
    with pytest.raises(ValueError, match="ruff . mypy is IN_PROGRESS"):
        checked_jobs(pr, pr["headRefOid"], paths)


def test_earlier_green_check_cannot_replace_missing_or_cancelled_results():
    pr = capture(2075)
    head = pr["headRefOid"]
    assert checked_jobs(pr, head, PACKAGE)[LINT_JOB] == 160614048506
    with pytest.raises(ValueError, match="different commit"):
        checked_jobs(pr, capture(2095)["headRefOid"], PACKAGE)
    rollup = contexts(pr)
    rollup["pageInfo"]["hasNextPage"] = True
    with pytest.raises(ValueError, match="incomplete"):
        checked_jobs(pr, head, PACKAGE)
    rollup["pageInfo"]["hasNextPage"] = False
    windows = next(c for c in rollup["nodes"] if c["name"] == "installed (windows-latest)")
    for result in ("CANCELLED", "SKIPPED", "NEUTRAL"):
        windows["conclusion"] = result
        with pytest.raises(ValueError, match=result):
            checked_jobs(pr, head, PACKAGE)
    rollup["nodes"].remove(windows)
    with pytest.raises(ValueError, match="windows-latest"):
        checked_jobs(pr, head, PACKAGE)


def test_a_skipped_workflow_is_only_optional_outside_its_paths():
    pr = capture(2112)
    assert checked_jobs(pr, pr["headRefOid"], QUALITY)[LINT_JOB] > 0
    assert ("docs-index", "build") not in required_jobs(QUALITY)
    with pytest.raises(ValueError, match="build"):
        checked_jobs(pr, pr["headRefOid"], [*QUALITY, "docs/docs/architecture/model-lineage.md"])
    with pytest.raises(ValueError, match="conda"):
        checked_jobs(pr, pr["headRefOid"], [*QUALITY, "pyproject.toml"])


def test_verify_rechecks_the_rollup_after_matching_the_actual_quality_log(monkeypatch):
    pr = capture(2075)
    args = ("2075", "main", pr["baseRefOid"], pr["headRefOid"])
    calls = []

    def read(command, **kwargs):
        if command[0] == "git":
            assert command[-1] == f"{args[2]}...{args[3]}"
            return PACKAGE[0] + "\0"
        assert command[-1].endswith("/jobs/160614048506/logs")
        return log.encode()

    def live(*inputs):
        assert inputs == args
        calls.append(inputs)
        return pr

    monkeypatch.setattr(merge_inputs, "check_live", live)
    monkeypatch.setattr(merge_inputs.subprocess, "check_output", read)
    log = pr["quality_line"]
    merge_inputs.verify_pr(*args)
    assert len(calls) == 2
    log = capture(2112)["quality_line"]
    with pytest.raises(ValueError, match="did not verify"):
        merge_inputs.verify_pr(*args)


def test_job_replacement_during_verification_requires_another_review(monkeypatch):
    first = capture(2075)
    second = capture(2075)
    job = next(c for c in contexts(second)["nodes"] if c["name"] == "codegen tests")
    replacement = next(c for c in contexts(capture(2112))["nodes"] if c["name"] == "codegen tests")
    job["databaseId"] = replacement["databaseId"]
    results = iter([first, second])
    monkeypatch.setattr(merge_inputs, "check_live", lambda *args: next(results))
    outputs = iter([PACKAGE[0] + "\0", first["quality_line"].encode()])
    monkeypatch.setattr(merge_inputs.subprocess, "check_output", lambda *a, **kw: next(outputs))
    with pytest.raises(ValueError, match="Required jobs changed"):
        merge_inputs.verify_pr("2075", "main", first["baseRefOid"], first["headRefOid"])
