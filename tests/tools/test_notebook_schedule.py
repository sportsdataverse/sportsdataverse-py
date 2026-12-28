"""A cancelled live job and a failed notebook must not resolve drift."""

from pathlib import Path

import pytest
import yaml

from tools.live_status import parse_summary


def test_independent_notebooks_required_for_recovery():
    workflow = Path(__file__).parents[2] / ".github/workflows/live-tests-cron.yml"
    jobs = yaml.safe_load(workflow.read_bytes())["jobs"]
    assert not jobs["notebooks"].get("needs")
    assert jobs["notebooks"]["permissions"] == {"contents": "read"}
    assert jobs["notebooks"]["if"] == "${{ !inputs.torvik_only }}"
    assert jobs["live"]["timeout-minutes"] == 240
    assert jobs["notebooks"]["timeout-minutes"] == 60
    (step,) = [step for step in jobs["notebooks"]["steps"] if "--nbmake" in step.get("run", "")]
    assert not step.get("continue-on-error")
    assert "--check-log pytest-notebooks.log" in step["run"]
    report = jobs["report"]
    receipts = jobs["receipts"]
    assert "receipts" in report["needs"]
    assert set(receipts["needs"]) == {"mlb", "live", "wbb", "notebooks"}
    assert receipts["permissions"] == {"contents": "read", "actions": "read"}
    assert receipts["steps"][-1]["run"] == "python3 -m tools.live_status --check-delivery"
    assert "github.run_attempt == 1" in receipts["if"]
    assert {"notebooks", "live", "mlb"} <= set(report["needs"])
    actions = [s for s in report["steps"] if s.get("uses", "").startswith("actions/github-script")]
    opened, closed = actions
    for job in ("live", "mlb", "notebooks"):
        assert f"needs.{job}.result == 'success'" in closed["if"]
        assert f"needs.{job}.result != 'success'" in opened["if"]
    assert "&& needs.notebooks.result == 'success'" in closed["if"]
    assert "&& needs.wbb.result == 'success'" in closed["if"]
    # A manual dispatch or partial retry cannot verify the scheduled pair.
    assert "&& github.event_name == 'schedule'" in closed["if"]
    assert "&& github.run_attempt == 1" in closed["if"]
    assert "||" not in closed["if"]
    assert "&& needs.receipts.result == 'success'" in closed["if"]
    assert "needs.receipts" not in opened["if"]
    assert "!inputs.torvik_only" in jobs["wbb"]["if"]
    assert "||" in opened["if"]


def test_december_25_notebook_failure_blocks_recovery():
    assert not parse_summary("1 failed, 31 passed in 722.44s (0:12:02)")["passed"]
    assert parse_summary("32 passed in 804.37s (0:13:24)")["passed"]
    with pytest.raises(ValueError, match="duplicate"):
        parse_summary("1 passed, 32 passed in 804.37s")


def test_the_mlb_job_runs_exactly_what_the_live_job_skips():
    """Baseball Savant's download gets its own time limit, and no MLB test falls between the two jobs."""
    workflow = Path(__file__).parents[2] / ".github/workflows/live-tests-cron.yml"
    jobs = yaml.safe_load(workflow.read_bytes())["jobs"]
    assert jobs["mlb"]["name"] == "MLB live tests"  # the name tools/live_status.py looks for
    assert not jobs["mlb"].get("needs")
    assert not jobs["mlb"].get("continue-on-error")
    assert "mlb" in jobs["report"]["needs"]
    assert jobs["mlb"]["permissions"] == {"contents": "read"}
    assert jobs["mlb"]["if"] == "${{ !inputs.torvik_only }}"
    (mlb,) = [s for s in jobs["mlb"]["steps"] if "pytest tests/mlb " in s.get("run", "")]
    (live,) = [s for s in jobs["live"]["steps"] if s.get("name") == "Run remaining live tests"]
    assert mlb["name"] == "Run MLB live tests"
    assert mlb["run"].count("pytest tests/mlb ") == 1
    assert live["run"].count("--ignore=tests/mlb ") == 1
    for step in (mlb, live):
        assert step["env"]["SDV_PY_LIVE_TESTS"] == "1"
        assert not step.get("continue-on-error")
        assert "set -o pipefail" in step["run"]
