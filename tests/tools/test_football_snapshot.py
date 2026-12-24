"""Release sample from nfl_model_pbp 1999, pinned in the December 24 manifest."""

import csv
import json
from copy import deepcopy
from pathlib import Path

import pytest

from tools.validation.football_snapshot import compare

ROOT = Path(__file__).resolve().parents[2]


def test_real_release_difference_preserves_unavailable_evidence():
    sample = json.loads((ROOT / "tests/fixtures/ci/football-1999.json").read_bytes())
    key = "nfl_model_pbp/model_pbp_1999.parquet"
    assert compare(sample, sample) == []
    with pytest.raises(ValueError, match="empty"):
        compare(sample, {})
    reduced = deepcopy(sample)
    reduced[key]["errors"].clear()
    (result,) = compare(sample, reduced)
    assert result["status"] == "same bytes, different validation"
    assert len(result["checks"]) == 6
    assert all(r["after"] is None for r in result["checks"])


def test_pinned_release_inventory_and_ledger_agree():
    folder = ROOT / "tools/validation/reports"
    pins = json.loads((folder / "football-pins-2026-12-24.json").read_bytes())
    with (folder / "football-drift-50892489224.csv").open(encoding="utf8") as stream:
        findings = list(csv.DictReader(stream))
    assert len(pins) == 76 and len(findings) == 45
    for row in findings:
        if row["dataset"] == "nfl_espn_adv_team":
            assert not row["violations"]
            continue
        counts = dict(item.split("=") for item in row["season_counts"].split(","))
        assert sum(map(int, counts.values())) == int(row["violations"])
        for season in counts:
            assert f"{row['dataset']}/model_pbp_{season}.parquet" in pins
