"""Read-only comparisons of the captured 1999 release receipt."""

import json
from copy import deepcopy
from pathlib import Path

import pytest

from tools.validation.football_snapshot import _unique, compare

_FILE = Path(__file__).parents[1] / "fixtures/ci/football-1999.json"


def test_invalid_identical_snapshots_cannot_pass():
    data = json.loads(_FILE.read_bytes())
    assert not compare(data, data)
    with pytest.raises(ValueError, match="duplicate"):
        json.loads(
            "{" + _FILE.read_text().strip()[1:-1] + "," + _FILE.read_text().strip()[1:], object_pairs_hook=_unique
        )
    key = next(iter(data))
    for name, value in [("sha256", "bad"), ("rows", False), ("rows", 0), ("errors", {"bad": {}})]:
        broken = deepcopy(data)
        broken[key][name] = value
        with pytest.raises(ValueError):
            compare(broken, broken)
    with pytest.raises(ValueError, match="key"):
        compare({"cfb_model_pbp/../" + key: data[key]}, data)


def test_changed_inventory_retains_evidence():
    data = json.loads(_FILE.read_bytes())
    key = next(iter(data))
    changed = {key.replace("1999", "1998"): data[key]}
    changes = compare(data, changed)
    assert {r["status"] for r in changes} == {"added", "missing"}
    assert all(r["rows"] == 44330 and len(r["errors"]) == 6 for r in changes)


def test_schema_discrepancies_do_not_need_row_samples():
    data = json.loads(_FILE.read_bytes())
    key = next(iter(data))
    after = deepcopy(data)
    missing = {"violations": None, "sample": None, "message": "missing required column 'play_id'"}
    after[key]["errors"]["schema_contract/play_id"] = missing
    (result,) = compare(data, after)
    assert any(row["after"] == missing for row in result["checks"])
    del missing["sample"]
    with pytest.raises(ValueError, match="errors"):
        compare(data, after)


@pytest.mark.parametrize("bad", [None, False, 0, 1, 3.5, 44331, float("inf"), float("nan"), "169"])
def test_row_counts_bound_the_sample_and_cannot_exceed_the_release(bad):
    data = json.loads(_FILE.read_bytes())
    first = next(iter(next(iter(data.values()))["errors"].values()))
    first["violations"] = bad
    with pytest.raises(ValueError, match="errors"):
        compare(data, data)


@pytest.mark.parametrize(("field", "bad"), [("message", " "), ("sample", []), ("sample", [None]), ("sample", [{}])])
def test_missing_row_evidence_cannot_pass_as_identical(field, bad):
    data = json.loads(_FILE.read_bytes())
    first = next(iter(next(iter(data.values()))["errors"].values()))
    first[field] = bad
    with pytest.raises(ValueError, match="errors"):
        compare(data, data)


def test_same_bytes_with_incompatible_row_counts_are_invalid():
    data = json.loads(_FILE.read_bytes())
    after = deepcopy(data)
    next(iter(after.values()))["rows"] -= 1
    with pytest.raises(ValueError, match="identical release bytes"):
        compare(data, after)


def test_changed_counts_need_the_release_denominator():
    original = json.loads(_FILE.read_bytes())
    prior = next(iter(original.values()))
    label = next(iter(prior["errors"]))
    replacement = deepcopy(original)
    current = next(iter(replacement.values()))
    current["sha256"] = "0" * 64
    current["rows"] //= 2
    issue = current["errors"][label]
    issue["violations"] -= 1
    issue["sample"].pop()
    (asset,) = compare(original, replacement)
    result = next(check for check in asset["checks"] if check["check"] == label)
    assert result["transition"] == "persisting"
    assert result["violation_delta"] == -1 and result["per_release_row"] == "higher"
    assert result["sample_changed"] and not result["message_changed"]
    del current["errors"][label]
    for left, right, status in [(original, replacement, "no_longer_reported"), (replacement, original, "new_finding")]:
        (asset,) = compare(left, right)
        issue = next(check for check in asset["checks"] if check["check"] == label)
        assert issue["transition"] == status and "per_release_row" not in issue


def test_changed_schema_scope_is_not_a_row_rate():
    original = json.loads(_FILE.read_bytes())
    replacement = deepcopy(original)
    current = next(iter(replacement.values()))
    label = "schema_contract/play_id"
    field = {"violations": None, "sample": None, "message": "Missing required column 'play_id'"}
    next(iter(original.values()))["errors"][label] = field
    current["errors"][label] = deepcopy(field)
    current["errors"][label]["message"] += " (review)"
    (asset,) = compare(original, replacement)
    issue = next(check for check in asset["checks"] if check["check"] == label)
    assert issue["transition"] == "schema_check" and issue["message_changed"]
    assert "per_release_row" not in issue
