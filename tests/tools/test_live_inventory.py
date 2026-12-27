"""Exercise both partition reports and reject mixed evidence."""

import json
from pathlib import Path

import pytest

from tools.live_inventory import Inventory, compare


def test_inventory_ids_are_disjoint_and_attempt_scoped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("GITHUB_RUN_ID", "52132879469")
    monkeypatch.setenv("GITHUB_RUN_ATTEMPT", "1")
    monkeypatch.setenv("GITHUB_SHA", "cbec801db9597a96da9ee1b6b9ec8d9620bf9b27")
    reports = []
    for lane, nodeid in (
        ("mlb", "tests/mlb/test_mlb_run_values_oracle.py::test_count_strike_run_value_sane_vs_real_capture"),
        ("other", request.node.nodeid),
    ):
        inventory = Inventory(lane)
        inventory.selected = [inventory.identity(nodeid)]
        inventory.pytest_sessionfinish(request.session, 1)
        reports.append(json.loads((tmp_path / f"inventory-{lane}.json").read_bytes()))
    assert compare(*reports)["mlb"]["counts"] == {"not_run": 1}
    mlb, other = reports
    with pytest.raises(ValueError, match="attempt"):
        compare(mlb, dict(other, attempt="2"))
    with pytest.raises(ValueError, match="Overlapping"):
        compare(mlb, dict(other, tests=mlb["tests"]))
    reference = dict(mlb, lane="reference", exit_code=0)
    with pytest.raises(ValueError, match="extra"):
        compare(mlb, other, reference)
    reference["tests"] = {**mlb["tests"], **other["tests"]}
    assert compare(mlb, other, reference)["reference_checked"]
    result = compare(mlb, other, reference)
    assert not result["both_partitions_finished"]
    assert result["run"] == "52132879469"
    for malformed in (dict(reference, exit_code=False), dict(reference, tests=list(reference["tests"]))):
        with pytest.raises(ValueError, match="reference"):
            compare(mlb, other, malformed)
