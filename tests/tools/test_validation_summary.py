"""Validation evidence from the scheduled run, separately from the Actions conclusion."""

import io
import json
from pathlib import Path
import zipfile

import pytest

from tools import weekly_checks as wc


def _archive(rows):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("findings_cfb_model_pbp.json", json.dumps(rows))
    return buf.getvalue()


def test_validation_contract():
    root = Path(__file__).resolve().parents[2]
    workflow = (root / ".github/workflows/validation-cron.yml").read_text(encoding="utf8")
    sources = json.loads((root / "tools/validation/raw_sources.json").read_text(encoding="utf8"))["sources"]
    datasets, warnings = wc.validation_names(workflow, sources)
    assert set(sources) < datasets and {"nfl_espn_adv_team", "cfb_model_pbp"} <= datasets
    assert {"run_skipped", "boxscore_parity_bball"} <= warnings
    with pytest.raises(ValueError):
        wc.validation_names(workflow.replace("'cfb_model_pbp'", "unknown"), sources)


def test_archive_counts_errors_and_only_gated_warnings():
    rows = [
        {"severity": "warn", "check": "sweep"},
        {"severity": "error", "check": "definitional"},
        {"severity": "warn", "check": "run_skipped"},
    ]
    counts = wc.validation_findings(_archive(rows), {"cfb_model_pbp"}, {"run_skipped"})
    assert counts == {"cfb_model_pbp": {"definitional": 1, "run_skipped": 1}}
    with pytest.raises(ValueError, match="missing"):
        wc.validation_findings(_archive(rows), {"cfb_model_pbp", "nba_raw"}, set())
    with pytest.raises(ValueError, match="malformed"):
        wc.validation_findings(_archive([{}]), {"cfb_model_pbp"}, set())


@pytest.mark.parametrize("attempt", [1, 2])
def test_green_job_does_not_imply_clean_data(monkeypatch, attempt):
    revision = "f1e43b2fce927b68f0dbc5130d78bf8d5abe3533"
    run = dict(
        id=50892489224,
        head_sha=revision,
        head_branch="main",
        event="schedule",
        run_attempt=attempt,
        conclusion="success",
        created_at="2026-12-21T20:31:33Z",
    )

    import hashlib

    blob = _archive([{"severity": "error", "check": "definitional"}] * 5)
    item = dict(
        id=17477961812,
        name="validation-findings-50892489224",
        expired=False,
        workflow_run=run,
        digest="sha256:" + hashlib.sha256(blob).hexdigest(),
    )

    def request(path):
        if path.startswith("workflows/"):
            return json.dumps({"workflow_runs": [run]})
        if path.startswith("runs/"):
            return json.dumps({"artifacts": [item]})
        assert path == "artifacts/17477961812/zip"
        return blob

    def contract(sha):
        assert sha == revision
        return {"cfb_model_pbp"}, set()

    monkeypatch.setattr(wc, "validation_contract", contract)
    audit = wc.Audit(request=request)
    report = wc.latest_validation(audit)
    assert report["workflow"] == "success"
    if attempt == 1:
        assert report["status"] == "drift" and report["gated_findings"] == 5
        assert not audit.errors
        item["digest"] = None
        assert wc.latest_validation(audit)["status"] == "unknown"
        assert audit.errors
    else:
        assert report["status"] == "unknown" and audit.errors
