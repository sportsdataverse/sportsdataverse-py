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
