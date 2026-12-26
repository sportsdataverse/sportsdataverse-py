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
    assert {"notebooks", "live"} <= set(report["needs"])
    actions = [s for s in report["steps"] if s.get("uses", "").startswith("actions/github-script")]
    opened, closed = actions
    for job in ("live", "notebooks"):
        assert f"needs.{job}.result == 'success'" in closed["if"]
        assert f"needs.{job}.result != 'success'" in opened["if"]
    assert "&& needs.notebooks.result == 'success'" in closed["if"]
    assert "&& needs.wbb.result == 'success'" in closed["if"]
    # A manual dispatch or partial retry cannot verify the scheduled pair.
    assert "&& github.event_name == 'schedule'" in closed["if"]
    assert "&& github.run_attempt == 1" in closed["if"]
    assert "||" not in closed["if"]
    assert "!inputs.torvik_only" in jobs["wbb"]["if"]
    assert "||" in opened["if"]


def test_december_25_notebook_failure_blocks_recovery():
    assert not parse_summary("1 failed, 31 passed in 722.44s (0:12:02)")["passed"]
    assert parse_summary("32 passed in 804.37s (0:13:24)")["passed"]
    with pytest.raises(ValueError, match="duplicate"):
        parse_summary("1 passed, 32 passed in 804.37s")
