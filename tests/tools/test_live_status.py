"""Real step conclusions and last notebook log line from Actions run 51378869830."""

import io
import json
import zipfile
from pathlib import Path

import pytest

from tools.live_status import live_report, notebook_summary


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
