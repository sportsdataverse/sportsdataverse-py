"""Keep incomplete and superseded coverage attempts off the badges branch."""

from pathlib import Path

import yaml


def test_coverage_badge_requires_the_successful_producers_artifact():
    workflow = Path(__file__).parents[2] / ".github/workflows/quality.yml"
    jobs = yaml.safe_load(workflow.read_bytes())["jobs"]
    coverage = jobs["coverage"]
    outputs = coverage["outputs"]
    (upload,) = [step for step in coverage["steps"] if step.get("id") == "upload"]
    assert upload["with"]["name"] == "coverage-scoreboard-${{ github.run_attempt }}"
    assert upload["with"]["if-no-files-found"] == "error"
    assert outputs["scoreboard_id"] == "${{ steps.upload.outputs.artifact-id }}"
    assert outputs["scoreboard_attempt"] == "${{ github.run_attempt }}"
    publish = jobs["coverage-badge"]
    assert publish["needs"] == "coverage"
    guard = " ".join(publish["if"].split())
    assert "||" not in guard
    for condition in (
        "!cancelled()",
        "github.ref == 'refs/heads/main'",
        "needs.coverage.result == 'success'",
        "needs.coverage.outputs.upload == 'success'",
        "needs.coverage.outputs.scoreboard_id != ''",
        "needs.coverage.outputs.scoreboard_attempt == github.run_attempt",
    ):
        assert condition in guard
    download = publish["steps"][0]["with"]
    assert download["artifact-ids"] == "${{ needs.coverage.outputs.scoreboard_id }}"
    assert download["merge-multiple"] and download["path"] == "art"
    assert "name" not in download
