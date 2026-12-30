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
    result = compare(mlb, other, reference)
    assert result["reference_checked"]
    assert not result["both_partitions_succeeded"]
    assert result["run"] == "52132879469"
    passed = [dict(report, exit_code=0, tests=dict.fromkeys(report["tests"], "passed")) for report in reports]
    assert compare(*passed, reference)["both_partitions_succeeded"]
    classified = [dict(part, live_ids=[]) for part in passed]
    result = compare(*classified, reference)
    assert result["mlb_live_marked"] == result["other_live_marked"] == {}
    assert not result["both_partitions_succeeded"]
    with pytest.raises(ValueError, match="live markers"):
        compare(dict(classified[0], live_ids=list(other["tests"])), classified[1])
    with pytest.raises(ValueError, match="reference"):
        compare(*passed, dict(reference, attempt="2"))
    for index in range(2):
        skipped = passed.copy()
        skipped[index] = dict(passed[index], tests=dict.fromkeys(passed[index]["tests"], "skipped"))
        assert not compare(*skipped, reference)["both_partitions_succeeded"]
    for malformed in (dict(reference, exit_code=False), dict(reference, tests=list(reference["tests"]))):
        with pytest.raises(ValueError, match="reference"):
            compare(mlb, other, malformed)


def test_checkpoint_is_private_and_cannot_certify_completion(
    request: pytest.FixtureRequest, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.chdir(tmp_path)
    inventory = Inventory("other")
    node = request.node.nodeid
    digest = inventory.identity(node)
    inventory.selected = [digest]
    inventory.pytest_runtest_logfinish(node)
    assert not capsys.readouterr().err
    inventory.outcomes[digest] = "passed"
    inventory.pytest_runtest_logfinish(node)
    log = capsys.readouterr().err
    assert "reported=1/1" in log and digest in log and node not in log
    assert not (tmp_path / "inventory-other.json").exists()


def test_capture_only_item_cannot_count_as_live(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch):
    # Exercise the actual collected item rather than guessing from the test path.
    monkeypatch.setattr(request.session, "items", [request.node])
    inventory = Inventory("reference")
    inventory.pytest_collection_finish(request.session)
    assert inventory.selected == [inventory.identity(request.node.nodeid)]
    assert inventory.live_ids == []
