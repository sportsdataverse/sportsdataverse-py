"""The drift-issue step of validation-cron.yml, run in node on real files: a run that did not happen gates."""

from __future__ import annotations

import datetime as dt
import json
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

CRON = Path(".github/workflows/validation-cron.yml")
NODE = shutil.which("node")


def _steps() -> list[dict]:
    return [s for j in yaml.safe_load(CRON.read_text(encoding="utf-8"))["jobs"].values() for s in j["steps"]]


def _run(cwd: Path) -> dict:
    """Run the drift step's own findings loop, up to where it starts calling GitHub."""
    (script,) = [s["with"]["script"] for s in _steps() if "allFindings" in s.get("with", {}).get("script", "")]
    program = (
        "const fs = require('fs'); const core = {warning() {}, info() {}};\n"
        + script[script.index("const datasets") : script.index("if (!anyError)")]
        + "\nconsole.log(JSON.stringify({anyError, allFindings}));"
    )
    done = subprocess.run([NODE, "-e", program], cwd=cwd, capture_output=True, check=True, encoding="utf-8")
    return json.loads(done.stdout)


#: CI runners ship node, so a missing one there fails instead of skipping.
needs_node = pytest.mark.skipif(NODE is None and not os.environ.get("CI"), reason="node is not installed")


@needs_node
@pytest.mark.parametrize("content", [None, "", '[{"check": "x"', '{"check": "x"}'])
def test_a_dataset_without_usable_findings_is_a_gated_skip(tmp_path, content):
    (tmp_path / "tools/validation").mkdir(parents=True)
    (tmp_path / "tools/validation/raw_sources.json").write_text('{"sources": {"nhl_raw": {}}}', encoding="utf-8")

    for ds in _run(tmp_path)["allFindings"]:
        (tmp_path / f"findings_{ds}.json").write_text("[]", encoding="utf-8")
    assert _run(tmp_path)["anyError"] is False  # every dataset ran and found nothing

    target = tmp_path / "findings_nhl_raw.json"
    target.unlink()
    if content is not None:
        target.write_text(content, encoding="utf-8")
    out = _run(tmp_path)
    assert out["anyError"] is True
    (skip,) = out["allFindings"].pop("nhl_raw")
    assert (skip["check"], skip["severity"]) == ("run_skipped", "warn")
    assert "findings_nhl_raw.json" in skip["message"]
    assert not any(out["allFindings"].values())
    # The ingest step and the artifact read the file, so the record has to be in it.
    assert json.loads(target.read_text(encoding="utf-8")) == [skip]


@needs_node
@pytest.mark.parametrize("config", [None, '{"sources": {}}'])
def test_an_unusable_raw_sources_config_gates(tmp_path, config):
    if config is not None:
        (tmp_path / "tools/validation").mkdir(parents=True)
        (tmp_path / "tools/validation/raw_sources.json").write_text(config, encoding="utf-8")
    out = _run(tmp_path)["allFindings"]
    assert [f["check"] for f in out["raw_sources"]] == ["run_skipped"]


@needs_node
def test_a_failed_write_does_not_stop_the_drift_step(tmp_path):
    (tmp_path / "findings_cfb_model_pbp.json").mkdir()  # reading and writing it both throw
    (tmp_path / "findings_wbb_espn_pbp.json").write_text('[{"check": "x", "severity": "error"}]', encoding="utf-8")
    out = _run(tmp_path)["allFindings"]
    assert [f["check"] for f in out["cfb_model_pbp"]] == ["run_skipped"]
    assert [f["check"] for f in out["wbb_espn_pbp"]] == ["x"]


def test_the_drift_step_always_runs_and_before_the_ingest():
    drift, ingest = (
        next(
            i for i, s in enumerate(_steps()) if key in str(s.get("with", {}).get("script", "")) + str(s.get("run", ""))
        )
        for key in ("allFindings", "platform_run.jq")
    )
    assert drift < ingest
    assert _steps()[drift]["if"] == _steps()[ingest]["if"] == "always()"


def test_cli_json_has_no_nan_and_keeps_dates(capsys):
    from tools.validation.cli import _emit

    sample = [{"x": float("inf"), "y": 1.5, "d": dt.date(2026, 12, 15)}]
    _emit([{"severity": "warn", "metric": float("nan"), "sample": sample}], as_json=True)
    out = json.loads(capsys.readouterr().out, parse_constant=lambda c: pytest.fail(f"{c} is not JSON"))
    assert out == [{"severity": "warn", "metric": None, "sample": [{"x": None, "y": 1.5, "d": "2026-12-15"}]}]


def test_every_skip_step_writes_a_gated_skip():
    skips = [s for s in _steps() if s.get("name", "").startswith("Skip ")]
    assert len(skips) == 3
    for s in skips:
        ds = s["name"].split()[1]
        assert '[{check: "run_skipped", severity: "warn"' in s["run"] and f'dataset: "{ds}"' in " ".join(
            s["run"].split()
        )
        assert s["run"].rstrip().endswith(f"> findings_{ds}.json")


@needs_node
def test_the_ingest_skips_unusable_files_and_every_ingested_dataset_is_aggregated(tmp_path):
    (ingest,) = [s["run"] for s in _steps() if "platform_run.jq" in s.get("run", "")]
    guard = ingest.index("""if ! jq -e 'type == "array"' "findings_${ds}.json" >/dev/null 2>&1; then""")
    assert guard < ingest.index("continue", guard) < ingest.index("payload=$(jq")
    ingested = set(re.findall(r'"(\w+) \w+ \$\{\w+_AVAILABLE\}"', ingest))
    assert len(ingested) == 7 and ingested <= set(_run(tmp_path)["allFindings"])
