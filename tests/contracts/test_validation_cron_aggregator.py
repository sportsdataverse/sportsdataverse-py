"""The drift-issue step of validation-cron.yml, run in node on real files: a run that did not happen gates."""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

CRON = Path(".github/workflows/validation-cron.yml")
NODE = shutil.which("node")


def _loader() -> str:
    """The step's own findings loop, up to where it starts calling GitHub."""
    jobs = yaml.safe_load(CRON.read_text(encoding="utf-8"))["jobs"].values()
    (script,) = [
        s["with"]["script"] for j in jobs for s in j["steps"] if "allFindings" in s.get("with", {}).get("script", "")
    ]
    return script[script.index("const datasets") : script.index("if (!anyError)")]


@pytest.mark.skipif(NODE is None, reason="node is not installed")
@pytest.mark.parametrize("content", [None, "", '[{"check": "x"', '{"check": "x"}'])
def test_a_dataset_without_usable_findings_is_a_gated_skip(tmp_path, content):
    (tmp_path / "tools/validation").mkdir(parents=True)
    (tmp_path / "tools/validation/raw_sources.json").write_text('{"sources": {"nhl_raw": {}}}', encoding="utf-8")
    program = (
        "const fs = require('fs'); const core = {warning() {}, info() {}};\n"
        + _loader()
        + "\nconsole.log(JSON.stringify({anyError, allFindings}));"
    )

    def run() -> dict:
        done = subprocess.run([NODE, "-e", program], cwd=tmp_path, capture_output=True, check=True, encoding="utf-8")
        return json.loads(done.stdout)

    for ds in run()["allFindings"]:
        (tmp_path / f"findings_{ds}.json").write_text("[]", encoding="utf-8")
    assert run()["anyError"] is False  # every dataset ran and found nothing

    target = tmp_path / "findings_nhl_raw.json"
    target.unlink()
    if content is not None:
        target.write_text(content, encoding="utf-8")
    out = run()
    assert out["anyError"] is True
    (skip,) = out["allFindings"].pop("nhl_raw")
    assert (skip["check"], skip["severity"]) == ("run_skipped", "warn")
    assert "findings_nhl_raw.json" in skip["message"]
    assert not any(out["allFindings"].values())


def test_no_skip_step_writes_an_empty_findings_file():
    assert "echo '[]' >" not in CRON.read_text(encoding="utf-8")
