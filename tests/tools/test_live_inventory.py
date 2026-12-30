"""Exercise both partition reports and reject mixed evidence."""

import json
from pathlib import Path
from types import SimpleNamespace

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
    with pytest.raises(ValueError, match="Incomplete reference"):
        compare(*classified, reference)
    result = compare(*classified, dict(reference, live_ids=[]))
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


def test_capture_only_item_cannot_count_as_live(request: pytest.FixtureRequest):
    # Exercise the actual collected item rather than guessing from the test path. Never replace the real
    # session's items: a pytest-xdist worker reads them after each test and dies when its test is missing.
    session = SimpleNamespace(items=[request.node])
    inventory = Inventory("reference")
    inventory.pytest_collection_finish(session)
    assert inventory.selected == [inventory.identity(request.node.nodeid)]
    assert inventory.live_ids == []


def test_collection_finish_respects_late_opt_in(request, monkeypatch, tmp_path):
    from tests.conftest import skip_if_no_live
    from tools.live_inventory import is_live

    monkeypatch.chdir(tmp_path)
    item = pytest.Function.from_parent(request.node.parent, name=request.node.name, callobj=request.node.obj)
    session = SimpleNamespace(items=[item], config=request.config)
    item.add_marker(pytest.mark.skipif(False, reason=skip_if_no_live.kwargs["reason"]))
    inventory = Inventory("other")
    inventory.pytest_collection_finish(session)
    assert not is_live(item) and inventory.live_ids == []
    item.add_marker(skip_if_no_live)
    assert is_live(item)
    inventory.pytest_sessionfinish(session, 0)
    report = json.loads(Path("inventory-other.json").read_bytes())
    assert not is_live(request.node)
    assert report["live_ids"] == inventory.selected


def test_same_live_selection_can_pass_with_or_without_observed_response():
    from tools.live_status import pending_responses

    # Repeated this selection in one process with set_cache_mode("memory").
    # The first request reached ESPN. The second returned the same 30 teams from cache.
    digest = Inventory.identity("tests/test_espn_live.py::test_espn_mlb_teams_site_returns_30_teams")
    assert digest == "1d5060d44fed659f7f09539cbbbbf88262800e9f083fe3545c73b612f3be53df"
    series = json.loads((Path(__file__).parents[1] / "fixtures/ci/split-delivery.json").read_bytes())
    mlb = dict(series["mlb"], live_ids=[], response_ids=[])
    other = dict(series["other"], tests={digest: "passed"}, live_ids=[digest], response_ids=[digest])
    reference = dict(series["reference"], tests=dict.fromkeys([*mlb["tests"], digest], "not_run"), live_ids=[digest])
    result = compare(mlb, other, reference)
    assert result["markers_checked"] and pending_responses(result) == ["mlb"]
    cached = compare(mlb, dict(other, response_ids=[]), reference)
    assert pending_responses(cached) == ["mlb", "other"]
    with pytest.raises(ValueError, match="markers disagree"):
        compare(mlb, other, dict(reference, live_ids=[]))
    with pytest.raises(ValueError, match="responses"):
        compare(mlb, dict(other, response_ids=[*mlb["tests"]]), reference)
