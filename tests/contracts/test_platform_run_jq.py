"""The cron's platform-ingest payload: run tools/validation/platform_run.jq with jq over canned findings."""

from __future__ import annotations

import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

JQ = shutil.which("jq") or next(
    (p for p in (str(Path.home() / ".local" / "bin" / "jq.exe"),) if Path(p).is_file()), None
)
PROGRAM = Path("tools/validation/platform_run.jq")
CORE = ["boundary_leakage", "constant_column", "extraction", "numeric_parity", "schema_contract", "sweep"]

pytestmark = pytest.mark.skipif(JQ is None, reason="jq is not installed")


def _payload(findings: list[dict], tmp_path: Path) -> dict:
    path = tmp_path / "findings.json"
    path.write_text(json.dumps(findings), encoding="utf-8")
    args = ["-n", "--slurpfile", "findings", str(path), "-f", str(PROGRAM)]
    for name in ("model_id", "sport", "run_name", "run_url", "repo", "branch", "sha"):
        args += ["--arg", name, name]
    out = subprocess.run([JQ, *args], capture_output=True, text=True, check=True, encoding="utf-8")
    return json.loads(out.stdout)


def _gate(gate: str, actual: float | None, expected: float, tol: float) -> dict:
    return {
        "check": "boxscore_parity_bball",
        "severity": "info",
        "message": gate,
        "locator": {"gate": gate, "tolerance_pp": tol},
        "expected": expected,
        "actual": actual,
    }


def _lte(name: str, observed: int) -> dict:
    return {"name": name, "threshold": 0, "observed": observed, "comparison": "lte", "passed": observed == 0}


def test_a_clean_box_parity_run(tmp_path):
    findings = [
        {"check": "sweep", "severity": "warn", "message": "athlete_id_2 null-rate"},
        _gate("espn_team:fga", 98.65, 98.65, 2.0),
        _gate("espn_team:fga:joined", 100.0, 100.0, 2.0),
    ]
    payload = _payload(findings, tmp_path)
    assert payload["status"] == "completed"
    assert payload["metrics"] == {"findings_total": 1, "findings_error": 0, "findings_warn": 1}
    assert payload["gates"] == [
        *[_lte(c, 0) for c in sorted([*CORE, "boxscore_parity_bball"])],
        _lte("boxscore_parity_bball:warn", 0),
        {"name": "espn_team:fga", "threshold": 96.65, "observed": 98.65, "comparison": "gte", "passed": True},
        {"name": "espn_team:fga:joined", "threshold": 98, "observed": 100.0, "comparison": "gte", "passed": True},
    ]
    assert payload["model_id"] == "model_id" and payload["tags"] == ["validation-cron"]


def test_a_regression_a_skip_and_an_unmeasured_rate_fail(tmp_path):
    findings = [
        {"check": "boxscore_parity_bball", "severity": "warn", "message": "'fga' regressed"},
        {"check": "run_skipped", "severity": "warn", "message": "not validated"},
        _gate("espn_team:fga", 95.0, 98.65, 2.0),
        _gate("espn_player:points", None, 99.8, 2.0),
    ]
    payload = _payload(findings, tmp_path)
    assert payload["status"] == "failed"
    assert payload["metrics"] == {"findings_total": 2, "findings_error": 0, "findings_warn": 2}
    gates = {g["name"]: g for g in payload["gates"]}
    assert gates["boxscore_parity_bball:warn"] == _lte("boxscore_parity_bball:warn", 1)
    assert gates["run_skipped:warn"] == _lte("run_skipped:warn", 1)
    assert gates["espn_team:fga"]["passed"] is False
    assert gates["espn_player:points"] == {
        "name": "espn_player:points",
        "threshold": 97.8,
        "observed": 0,
        "comparison": "gte",
        "passed": False,
    }


def test_a_model_pbp_payload_keeps_its_meaning(tmp_path):
    """cfb / nfl model_pbp: only the error-count gates; failed exactly when an ERROR fired; INFOs count."""
    findings = [
        {"check": "numeric_parity", "severity": "info", "message": "no reference frame"},
        {"check": "schema_contract", "severity": "error", "message": "missing column"},
        {"check": "sweep", "severity": "warn", "message": "null-rate"},
    ]
    payload = _payload(findings, tmp_path)
    assert payload["status"] == "failed"
    assert payload["metrics"] == {"findings_total": 3, "findings_error": 1, "findings_warn": 1}
    assert payload["gates"] == [_lte(c, 1 if c == "schema_contract" else 0) for c in CORE]
    assert _payload([], tmp_path)["status"] == "completed"


def test_the_gated_checks_match_the_drift_step():
    cron = Path(".github/workflows/validation-cron.yml").read_text(encoding="utf-8")
    drift = re.search(r"GATED_WARN = new Set\(\[([^\]]*)\]\)", cron).group(1)
    ingest = re.search(r"^\[([^\]]*)\] as \$gated", PROGRAM.read_text(encoding="utf-8"), re.M).group(1)
    assert set(re.findall(r"'([^']+)'", drift)) == set(re.findall(r'"([^"]+)"', ingest))
    assert "-f tools/validation/platform_run.jq" in cron
